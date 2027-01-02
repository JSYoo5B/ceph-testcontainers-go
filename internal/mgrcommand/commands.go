package mgrcommand

import (
	"encoding/json"
	"errors"
	"slices"
)

// commandList is a decoded get_command_descriptions reply: the leading literal
// words of each command signature.
type commandList [][]string

// parseCommands decodes a get_command_descriptions reply. A reply that is not
// a non-empty command map is an error, never an empty command list.
func parseCommands(data []byte) (commandList, error) {
	var raw map[string]struct {
		Signature []json.RawMessage `json:"sig"`
	}
	if err := json.Unmarshal(data, &raw); err != nil || len(raw) == 0 {
		return nil, errors.New("decode the command descriptions")
	}
	commands := make(commandList, 0, len(raw))
	for _, command := range raw {
		var words []string
		for _, element := range command.Signature {
			var word string
			if json.Unmarshal(element, &word) != nil {
				break
			}
			words = append(words, word)
		}
		commands = append(commands, words)
	}
	return commands, nil
}

// listed reports whether a command's literal prefix is exactly words: its
// signature starts with those words and continues, if at all, with an
// argument rather than another literal word.
func (c commandList) listed(words ...string) bool {
	if len(words) == 0 {
		return false
	}
	return slices.ContainsFunc(c, func(prefix []string) bool { return slices.Equal(prefix, words) })
}
