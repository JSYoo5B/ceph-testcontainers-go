package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

func kindOf(root any) string {
	switch root.(type) {
	case document:
		return "Cluster"
	case realm:
		return "RGWMultisite"
	case rbdDocument:
		return "RBDMirror"
	case fsDocument:
		return "CephFSMirror"
	default:
		panic("unknown document type")
	}
}

type header map[string]json.RawMessage

func (h header) selectRoot(kind string) (string, error) {
	if h["apiVersion"] == nil && h["kind"] == nil && h["spec"] == nil {
		if string(h["Version"]) != "1" {
			return "", fmt.Errorf("$.Version: require version 1")
		}
		return "$", nil
	}
	var version, name string
	if json.Unmarshal(h["apiVersion"], &version) != nil || version != "v1" {
		return "", fmt.Errorf("$.apiVersion: require v1")
	}
	if json.Unmarshal(h["kind"], &name) != nil || name != kind {
		return "", fmt.Errorf("$.kind: require %s", kind)
	}
	if h["spec"] == nil {
		return "", fmt.Errorf("$.spec: required")
	}
	if h["Version"] != nil {
		return "", fmt.Errorf("$.Version: mixed envelopes")
	}
	return "$.spec", nil
}

// Preserve raw values until the version is known. Legacy keys (including
// duplicates) must still reach the strict field walker in input order.
func payload(data []byte, kind string) ([]byte, string, error) {
	trimmed := bytes.TrimLeft(data, " \r\t\n")
	if len(trimmed) > 0 && trimmed[0] != '{' && trimmed[0] != '[' {
		var err error
		data, err = yamlJSON(data, kind)
		if err != nil {
			return nil, "", err
		}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, "", fmt.Errorf("$: expected object")
	}
	h := header{}
	extra := false
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, "", fmt.Errorf("$: invalid key near byte %d", dec.InputOffset())
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return nil, "", fmt.Errorf("$: invalid value near byte %d", dec.InputOffset())
		}
		name, _ := key.(string)
		switch name {
		case "Version", "apiVersion", "kind", "spec", "$schema":
			if h[name] != nil {
				return nil, "", fmt.Errorf("$.%s: duplicate field", name)
			}
			h[name] = value
		default:
			extra = true
		}
	}
	if _, err := dec.Token(); err != nil {
		return nil, "", fmt.Errorf("$: incomplete object")
	}
	path, err := h.selectRoot(kind)
	if err != nil {
		return nil, "", err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, "", fmt.Errorf("$: trailing data")
	}
	if hint := h["$schema"]; hint != nil && hint[0] != '"' {
		return nil, "", fmt.Errorf("$.$schema: expected string")
	}
	if path == "$.spec" {
		if extra {
			return nil, "", fmt.Errorf("$: unknown field")
		}
		return h["spec"], path, nil
	}
	return data, path, nil
}
