package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Inspect syntax nodes directly. Decoding into a map first would resolve
// merges, expand aliases and lose the original spelling of numbers.
func yamlJSON(data []byte, kind string, fields reflect.Type) ([]byte, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc, extra yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, yamlSyntax(data, err)
	}
	if err := dec.Decode(&extra); err != io.EOF {
		if err != nil {
			return nil, yamlSyntax(data, err)
		}
		return nil, fmt.Errorf("$: expected one YAML mapping at line %d", extra.Line)
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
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
	path, err := h.selectRoot(kind)
	if err != nil {
		return nil, err
	}
	for i := 0; i < len(root.Content); i += 2 {
		key := root.Content[i]
		if key.Value == "$schema" {
			continue
		}
		if path == "$.spec" {
			if key.Value == "apiVersion" || key.Value == "kind" || key.Value == "spec" {
				continue
			}
		} else if f, ok := fields.FieldByName(key.Value); ok && f.IsExported() {
			continue
		}
		return nil, fmt.Errorf("$: unknown field at line %d", key.Line)
	}
	v, err := yamlValue(root)
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

// yaml/v3's parser.fail prints a one-based scanner mark but a zero-based
// parser mark. It prefers the enclosing construct's mark when available.
// Match only fixed parser problems from parserc.go. Never echo the problem:
// an undefined alias, for example, includes the input name.
func yamlSyntax(data []byte, err error) error {
	text, marked := strings.CutPrefix(err.Error(), "yaml: line ")
	number, problem, ok := strings.Cut(text, ": ")
	line, parseErr := strconv.Atoi(number)
	if !marked || !ok || parseErr != nil || line <= 0 {
		return fmt.Errorf("$: invalid YAML")
	}
	switch problem {
	case "did not find expected <stream-start>", "did not find expected <document start>",
		"did not find expected node content", "did not find expected '-' indicator",
		"did not find expected key", "did not find expected ',' or ']'", "did not find expected ',' or '}'",
		"found undefined tag handle", "found duplicate %YAML directive", "found duplicate %TAG directive",
		"found incompatible YAML document":
		line++
	case "found a tab character that violates indentation", "found a tab character where an indentation space is expected":
		line = indentTabLine(data, line)
	}
	return fmt.Errorf("$: invalid YAML near line %d", line)
}

// A tab can be reported against the scalar that precedes it. Count YAML
// line breaks from the source, including blank lines and CRLF pairs.
var yamlBreak = regexp.MustCompile("\r\n|[\r\n\u0085\u2028\u2029]")

func indentTabLine(data []byte, mark int) int {
	line := 0
	for row := range bytes.SplitSeq(yamlBreak.ReplaceAllLiteral(data, []byte("\n")), []byte("\n")) {
		line++
		if line >= mark && bytes.HasPrefix(bytes.TrimLeft(row, " "), []byte("\t")) {
			return line
		}
	}
	return mark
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
