package clusterutil

import (
	"encoding/json"
	"errors"
	"slices"
)

// CommandListed reports whether a get_command_descriptions reply lists the
// command whose literal prefix is exactly words: the signature starts with
// those words and continues, if at all, with an argument rather than another
// literal word. A reply that is not a non-empty command map is an error,
// never an absent command.
func CommandListed(data []byte, words ...string) (bool, error) {
	var commands map[string]struct {
		Signature []json.RawMessage `json:"sig"`
	}
	if err := json.Unmarshal(data, &commands); err != nil || len(commands) == 0 || len(words) == 0 {
		return false, errors.New("decode the command descriptions")
	}
	for _, command := range commands {
		if len(command.Signature) < len(words) {
			continue
		}
		prefix := make([]string, len(words))
		literal := true
		for i := range words {
			if json.Unmarshal(command.Signature[i], &prefix[i]) != nil {
				literal = false
				break
			}
		}
		if !literal || !slices.Equal(prefix, words) {
			continue
		}
		var next string
		if len(command.Signature) == len(words) || json.Unmarshal(command.Signature[len(words)], &next) != nil {
			return true, nil
		}
	}
	return false, nil
}
