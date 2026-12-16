package ceph

import (
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"unicode"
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

// decodeConfiguration decodes the output of config dump.
func decodeConfiguration(data []byte) ([]ConfigEntry, error) {
	var rows []struct {
		ConfigEntry
		StoredValue *string `json:"value"`
	}
	if err := json.Unmarshal(data, &rows); err != nil || rows == nil {
		return nil, errors.New("decode central Ceph configuration")
	}
	entries := make([]ConfigEntry, 0, len(rows))
	seen := make(map[string]bool)
	for _, row := range rows {
		entry := row.ConfigEntry
		// Native module options contain paths, and arbitrary stored string values
		// need not satisfy the input restrictions of this fixture's setters.
		name := entry.Name
		if strings.HasPrefix(name, "mgr/") {
			// Check the path shape without folding the stored identity.
			name = strings.ToLower(name)
		}
		setting, err := normalizeConfigSetting(ConfigSetting{Section: entry.Section, Mask: entry.Mask, Name: name})
		if err != nil || setting.Mask != entry.Mask || setting.Name != name || row.StoredValue == nil {
			return nil, errors.New("invalid stored Ceph configuration entry")
		}
		setting.Name = entry.Name
		key := configOverrideKey(setting)
		if seen[key] {
			return nil, errors.New("duplicate stored Ceph configuration entry")
		}
		seen[key] = true
		entry.Value = *row.StoredValue
		entries = append(entries, entry)
	}
	return entries, nil
}
