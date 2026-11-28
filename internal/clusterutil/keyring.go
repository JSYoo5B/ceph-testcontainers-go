package clusterutil

import "strings"

// KeyringKeyLine is one key entry of a keyring section: its value, trimmed,
// and the index of its line in the keyring split at "\n".
type KeyringKeyLine struct {
	Value string
	Line  int
}

// KeyringKeys scans keyring and returns the key entries of the section of
// entity. A section header is a line that, trimmed, starts with '[' and ends
// with ']'; its name is the trimmed text between them, so "[ osd.0 ]" names
// osd.0. A key entry is a line of that section whose name before '=' is
// "key", trimmed.
func KeyringKeys(keyring []byte, entity string) []KeyringKeyLine {
	var keys []KeyringKeyLine
	section := ""
	for index, line := range strings.Split(string(keyring), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			section = strings.TrimSpace(trimmed[1 : len(trimmed)-1])
			continue
		}
		if name, value, ok := strings.Cut(trimmed, "="); ok && section == entity && strings.TrimSpace(name) == "key" {
			keys = append(keys, KeyringKeyLine{Value: strings.TrimSpace(value), Line: index})
		}
	}
	return keys
}
