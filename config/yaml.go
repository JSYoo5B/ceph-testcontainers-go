package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"

	"go.yaml.in/yaml/v3"
)

// Inspect syntax nodes directly. Decoding into a map first would resolve
// merges, expand aliases and lose the original spelling of numbers.
func yamlJSON(data []byte, kind string) ([]byte, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc, extra yaml.Node
	if dec.Decode(&doc) != nil || dec.Decode(&extra) != io.EOF || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("$: expected one YAML mapping")
	}
	root := doc.Content[0]
	h := header{}
	for i := 0; i < len(root.Content); i += 2 {
		name := root.Content[i].Value
		switch name {
		case "Version", "apiVersion", "kind", "spec":
			if h[name] != nil {
				return nil, fmt.Errorf("$.%s: duplicate field", name)
			}
			n := root.Content[i+1]
			h[name] = json.RawMessage("null")
			if n.Kind == yaml.ScalarNode {
				if name == "Version" && n.Tag == "!!int" && n.Value == "1" {
					h[name] = json.RawMessage("1")
				}
				if n.Tag == "!!str" {
					h[name], _ = json.Marshal(n.Value)
				}
			}
		}
	}
	if _, err := h.selectRoot(kind); err != nil {
		return nil, err
	}
	v, err := yamlValue(root)
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

var decimal = regexp.MustCompile("^(0|[1-9][0-9]*)$")

func yamlValue(n *yaml.Node) (any, error) {
	invalid := func() error { return fmt.Errorf("$: unsupported YAML at line %d", n.Line) }
	if n.Anchor != "" || n.Style&yaml.TaggedStyle != 0 {
		return nil, invalid()
	}
	switch n.Kind {
	case yaml.MappingNode:
		m := map[string]any{}
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			if k.Kind != yaml.ScalarNode || k.Tag != "!!str" || k.Anchor != "" || k.Style&yaml.TaggedStyle != 0 || k.Value == "<<" {
				return nil, invalid()
			}
			if _, ok := m[k.Value]; ok {
				return nil, fmt.Errorf("$: duplicate field at line %d", k.Line)
			}
			v, err := yamlValue(n.Content[i+1])
			if err != nil {
				return nil, err
			}
			m[k.Value] = v
		}
		return m, nil
	case yaml.SequenceNode:
		a := make([]any, len(n.Content))
		for i, c := range n.Content {
			v, err := yamlValue(c)
			if err != nil {
				return nil, err
			}
			a[i] = v
		}
		return a, nil
	case yaml.ScalarNode:
		switch n.Tag {
		case "!!str":
			return n.Value, nil
		case "!!bool":
			if n.Value == "true" || n.Value == "false" {
				return n.Value == "true", nil
			}
		case "!!int":
			if decimal.MatchString(n.Value) {
				return json.Number(n.Value), nil
			}
		}
	}
	return nil, invalid()
}
