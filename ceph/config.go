package ceph

import (
	"errors"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// ConfigSetting addresses one entry in the MON configuration database. Section
// is global, mon, mgr, osd, mds, client or a specific identity such as osd.0.
// Mask is optional: class:ssd, host:node-a or host:node-a/class:ssd. These stored
// settings have lower precedence than local files, argv and runtime overrides.
type ConfigSetting struct {
	Section, Mask, Name, Value string
}

// ConfigEntry reports an exact stored entry rather than an inherited/default
// value. Configuration may contain sensitive values; log selected fields only.
type ConfigEntry struct {
	Section            string `json:"section"`
	Mask               string `json:"mask"`
	Name               string `json:"name"`
	Value              string `json:"value"`
	Level              string `json:"level"`
	CanUpdateAtRuntime bool   `json:"can_update_at_runtime"`
}

// configNamePart is one component of an option name or of an MGR module
// option path.
var configNamePart = regexp.MustCompile(`^[a-z][a-z0-9_]{0,127}$`)
var configMaskKindPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,127}$`)
var configIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

func normalizeConfigSetting(setting ConfigSetting) (ConfigSetting, error) {
	section, id, hasID := strings.Cut(setting.Section, ".")
	if !slices.Contains([]string{"global", "mon", "mgr", "osd", "mds", "client"}, section) || (hasID && (section == "global" || !configIDPattern.MatchString(id))) {
		return setting, invalid(errors.New("invalid Ceph configuration section"))
	}
	name, ok := normalizeConfigName(setting.Name)
	if !ok || strings.IndexFunc(setting.Value, unicode.IsControl) != -1 {
		return setting, invalid(errors.New("invalid Ceph configuration name or value"))
	}
	setting.Name = name
	if setting.Mask != "" {
		parts := strings.Split(setting.Mask, "/")
		if len(parts) > 2 {
			return setting, invalid(errors.New("configuration mask accepts one location and one device class"))
		}
		var location, class string
		for _, part := range parts {
			kind, value, ok := strings.Cut(part, ":")
			if !ok || !configMaskKindPattern.MatchString(kind) || !crushLocationName.MatchString(value) {
				return setting, invalid(errors.New("invalid Ceph configuration mask"))
			}
			if kind == "class" {
				if class != "" {
					return setting, invalid(errors.New("duplicate configuration class mask"))
				}
				class = part
			} else {
				if location != "" {
					return setting, invalid(errors.New("duplicate configuration location mask"))
				}
				location = part
			}
		}
		if location != "" && class != "" {
			setting.Mask = location + "/" + class
		} else if location != "" {
			setting.Mask = location
		} else {
			setting.Mask = class
		}
	}
	return setting, nil
}

// normalizeConfigName spells an option name, or each component of an MGR
// module option path, with underscores for hyphens. The manager component of
// a localized module option, mgr/<module>/<mgr name>/<option>, is a daemon
// name: it is kept as given and must be a valid MGR name, so distinct
// managers keep distinct keys.
func normalizeConfigName(name string) (string, bool) {
	parts := strings.Split(name, "/")
	localized := len(parts) == 4 && parts[0] == "mgr"
	for i, part := range parts {
		if localized && i == 2 {
			if validateDaemonName("MGR", part) != nil {
				return "", false
			}
			continue
		}
		parts[i] = strings.ReplaceAll(part, "-", "_")
		if !configNamePart.MatchString(parts[i]) {
			return "", false
		}
	}
	return strings.Join(parts, "/"), true
}

func configWho(setting ConfigSetting) string {
	if setting.Mask != "" {
		return setting.Section + "/" + setting.Mask
	}
	return setting.Section
}

func configOverrideKey(setting ConfigSetting) string { return configWho(setting) + "/" + setting.Name }

func findConfigEntry(entries []ConfigEntry, setting ConfigSetting) *ConfigEntry {
	for _, entry := range entries {
		if entry.Section == setting.Section && entry.Mask == setting.Mask && entry.Name == setting.Name {
			copy := entry
			return &copy
		}
	}
	return nil
}

// A base module name in JSON can stand for a single localized option, even
// when there is no duplicate. Resolve names before checking key uniqueness.
func decodeConfigRows(data []byte) ([]ConfigEntry, error) {
	var rows []struct {
		ConfigEntry
		StoredValue *string `json:"value"`
	}
	if err := strictjson.Decode(data, &rows, strictjson.Options{RejectNull: true}); err != nil || rows == nil {
		return nil, errors.New("decode central Ceph configuration")
	}
	entries := make([]ConfigEntry, len(rows))
	for i, row := range rows {
		if row.StoredValue == nil {
			return nil, errors.New("invalid stored Ceph configuration entry")
		}
		entries[i] = row.ConfigEntry
		entries[i].Value = *row.StoredValue
	}
	return entries, nil
}

func validateConfigEntries(entries []ConfigEntry) error {
	seen := make(map[string]bool)
	for _, entry := range entries {
		// Native module options contain paths, and arbitrary stored string values
		// need not satisfy the input restrictions of this fixture's setters.
		name := entry.Name
		if strings.HasPrefix(name, "mgr/") {
			// Check the path shape without folding the stored identity.
			name = strings.ToLower(name)
		}
		setting, err := normalizeConfigSetting(ConfigSetting{Section: entry.Section, Mask: entry.Mask, Name: name})
		if err != nil || setting.Mask != entry.Mask || setting.Name != name {
			return errors.New("invalid stored Ceph configuration entry")
		}
		setting.Name = entry.Name
		key := configOverrideKey(setting)
		if seen[key] {
			return errors.New("duplicate stored Ceph configuration entry")
		}
		seen[key] = true
	}
	return nil
}

// ConfigMonitor traverses the same options for both formats. The plain
// TextTable prints the stored key, while some JSON formatters print the
// module option definition without its manager. Check the complete rows
// against the JSON snapshot. Only the option column may supply new data.
var configTableHeader = regexp.MustCompile(`^WHO  +MASK  +LEVEL  +OPTION  +VALUE  +RO$`)

func resolveConfigNames(entries []ConfigEntry, table string) error {
	mismatch := errors.New("cannot reconcile stored Ceph configuration with plain config dump")
	header, rows, ok := strings.Cut(table, "\n")
	if !ok || !configTableHeader.MatchString(header) {
		return mismatch
	}
	mask, level := strings.Index(header, "MASK"), strings.Index(header, "LEVEL")
	option, value := strings.Index(header, "OPTION"), strings.Index(header, "VALUE")
	ro := strings.Index(header, "RO")
	for i, entry := range entries {
		// TextTable pads by byte length. Stored values may include spaces,
		// newlines and even text that looks like another row.
		if len(rows) <= len(header) || rows[len(header)] != '\n' {
			return mismatch
		}
		row := rows[:len(header)]
		rows = rows[len(header)+1:]
		name := strings.TrimRight(row[option:value], " ")
		flag := "*"
		if entry.CanUpdateAtRuntime {
			flag = ""
		}
		if !configCell(row[:mask], entry.Section) || !configCell(row[mask:level], entry.Mask) ||
			!configCell(row[level:option], entry.Level) || !configCell(row[option:value], name) ||
			!configCell(row[value:ro], entry.Value) || strings.TrimRight(row[ro:], " ") != flag {
			return mismatch
		}
		if name != entry.Name {
			parts := strings.Split(name, "/")
			if len(parts) != 4 || parts[0] != "mgr" || entry.Name != "mgr/"+parts[1]+"/"+parts[3] {
				return mismatch
			}
			entries[i].Name = name
		}
	}
	if rows != "" {
		return mismatch
	}
	return nil
}

func configCell(cell, value string) bool {
	padding, ok := strings.CutPrefix(cell, value)
	return ok && len(padding) >= 2 && strings.Trim(padding, " ") == ""
}
