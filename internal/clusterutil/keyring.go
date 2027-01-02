package clusterutil

import (
	"errors"
	"strings"
)

// SectionName parses one trimmed configuration or keyring header.
func SectionName(header string) (string, error) {
	if !strings.HasPrefix(header, "[") || !strings.HasSuffix(header, "]") || strings.Count(header, "[") != 1 || strings.Count(header, "]") != 1 {
		return "", errors.New("ambiguous configuration section")
	}
	name := strings.TrimSpace(header[1 : len(header)-1])
	if name == "" {
		return "", errors.New("ambiguous configuration section")
	}
	return name, nil
}

// KeyringKeyLine is one key entry of a keyring section: its value, trimmed,
// and the index of its line in the keyring split at "\n".
type KeyringKeyLine struct {
	Value string
	Line  int
}

// KeyringKeys scans keyring and returns the key entries of the section of
// entity. A section header is a line that, trimmed, starts with a single '[' and ends
// with ']'; its name is the trimmed text between them, so "[ osd.0 ]" names
// osd.0. A key entry is a line of that section whose name before '=' is
// "key", trimmed.
func KeyringKeys(keyring []byte, entity string) []KeyringKeyLine {
	var keys []KeyringKeyLine
	section := ""
	for index, line := range strings.Split(string(keyring), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") {
			section, _ = SectionName(trimmed)
			continue
		}
		if name, value, ok := strings.Cut(trimmed, "="); ok && section == entity && strings.TrimSpace(name) == "key" {
			keys = append(keys, KeyringKeyLine{Value: strings.TrimSpace(value), Line: index})
		}
	}
	return keys
}

// KeyringKey returns the first key of entity in a Ceph keyring, or "".
func KeyringKey(keyring []byte, entity string) string {
	if keys := KeyringKeys(keyring, entity); len(keys) > 0 {
		return keys[0].Value
	}
	return ""
}
