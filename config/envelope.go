package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
)

func kindOf(root any) string {
	switch root.(type) {
	case clusterInput:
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

func headerKey(name string) bool {
	switch name {
	case "Version", "cephtestcontainers", "Cluster", "RGWMultisite", "RBDMirror", "CephFSMirror", "$schema":
		return true
	}
	return false
}

func (h header) selectRoot(kind string) (string, error) {
	if h["Version"] != nil {
		if string(h["Version"]) != "1" {
			return "", fmt.Errorf("$.Version: require version 1")
		}
		if h["cephtestcontainers"] != nil {
			return "", fmt.Errorf("$.Version: mixed envelopes")
		}
		return "$", nil
	}
	var version string
	if json.Unmarshal(h["cephtestcontainers"], &version) != nil || version != "v1" {
		return "", fmt.Errorf("$.cephtestcontainers: require v1")
	}
	if h[kind] == nil {
		return "", fmt.Errorf("$.%s: required", kind)
	}
	if len(h) != 2 {
		return "", fmt.Errorf("$: expected only cephtestcontainers and %s", kind)
	}
	return "$." + kind, nil
}

// A negative base denotes synthesized JSON with no source byte offsets.
type sourceDecoder struct {
	*json.Decoder
	base int64
}

func (d sourceDecoder) location() string {
	if d.base < 0 {
		return ""
	}
	return fmt.Sprintf(" near byte %d", d.base+d.InputOffset())
}

type body struct {
	data []byte
	path string
	base int64
}

// Preserve raw values until the version is known. Legacy keys (including
// duplicates) must still reach the strict field walker in input order.
func payload(data []byte, kind string, fields reflect.Type) (body, error) {
	var base int64
	trimmed := bytes.TrimLeft(data, " \r\t\n")
	if bytes.HasPrefix(trimmed, []byte("\ufeff")) {
		return body{}, fmt.Errorf("$: unexpected byte order mark")
	}
	if len(trimmed) > 0 && trimmed[0] != '{' && trimmed[0] != '[' {
		var err error
		base = -1
		data, err = yamlJSON(data, kind, fields)
		if err != nil {
			return body{}, err
		}
	}
	// Interleaving Token and Decode can skew scanner offsets. Use a
	// whole-document scan for the one-based position of a syntax error.
	if base >= 0 && !json.Valid(data) {
		var raw json.RawMessage
		if syntax, ok := json.Unmarshal(data, &raw).(*json.SyntaxError); ok {
			return body{}, fmt.Errorf("$: invalid JSON or trailing data near byte %d", syntax.Offset)
		}
	}
	dec := sourceDecoder{json.NewDecoder(bytes.NewReader(data)), base}
	settingsBase := base
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return body{}, fmt.Errorf("$: expected object")
	}
	h := header{}
	extra := false
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return body{}, fmt.Errorf("$: invalid key%s", dec.location())
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return body{}, fmt.Errorf("$: invalid value%s", dec.location())
		}
		name, _ := key.(string)
		if headerKey(name) {
			if h[name] != nil {
				return body{}, fmt.Errorf("$.%s: duplicate field", name)
			}
			h[name] = value
			if name == kind && base >= 0 {
				// RawMessage begins at the first value byte, after any whitespace.
				settingsBase = dec.InputOffset() - int64(len(value))
			}
		} else {
			extra = true
		}
	}
	if _, err := dec.Token(); err != nil {
		return body{}, fmt.Errorf("$: incomplete object")
	}
	path, err := h.selectRoot(kind)
	if err != nil {
		return body{}, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return body{}, fmt.Errorf("$: trailing data")
	}
	if hint := h["$schema"]; hint != nil && hint[0] != '"' {
		return body{}, fmt.Errorf("$.$schema: expected string")
	}
	if path != "$" {
		if extra {
			return body{}, fmt.Errorf("$: unknown field")
		}
		return body{h[kind], path, settingsBase}, nil
	}
	return body{data, path, base}, nil
}
