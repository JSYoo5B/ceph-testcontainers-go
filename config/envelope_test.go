package config

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

func TestEnvelopeRefusals(t *testing.T) {
	for input, path := range map[string]string{
		`{"spec":{"private":null},"kind":"Cluster","apiVersion":"v2"}`:               "$.apiVersion",
		"spec: {private: null}\nkind: Cluster\napiVersion: v2":                       "$.apiVersion",
		`{"apiVersion":"v1","spec":{}}`:                                              "$.kind",
		`{"apiVersion":"v1","kind":"Cluster"}`:                                       "$.spec",
		`{"apiVersion":"v1","kind":"Cluster","spec":{"Version":1}}`:                  "$.spec",
		`{"apiVersion":"v1","kind":"Cluster","spec":{},"Version":1}`:                 "$.Version",
		`{"apiVersion":"v1","kind":"Cluster","spec":{},"private":true}`:              "unknown",
		`{"apiVersion":"v1","kind":"Cluster","spec":{},"sp\u0065c":{}}`:              "duplicate",
		`{"apiVersion":"v1","kind":"Cluster","spec":{"OSDs":{"Count":1,"Count":2}}}`: "$.spec.OSDs.Count",
		`{"Version":1,"$schema":null}`:                                               "$.$schema",
		`{"Version":1,"$schema":"private","$schema":"private"}`:                      "duplicate",
		`{"$schema":"Cluster","apiVersion":"v1","kind":"RGWMultisite","spec":{}}`:    "$.kind",
		"apiVersion: v1\nkind: RBDMirror\nspec: {}":                                  "$.kind",
	} {
		_, err := Decode([]byte(input))
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "private") {
			t.Errorf("%q: %v", input, err)
		}
	}
	for _, input := range []string{`{"Version":1,"$schema":"https://invalid.example/schema"}`, "Version: 1\n$schema: 'local'"} {
		if _, err := Decode([]byte(input)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestYAMLSubset(t *testing.T) {
	for _, bad := range []string{
		"Monitors: 01", "Monitors: 0x1", "Monitors: 1_0", "Monitors: 1.0", "Monitors: +1", "Monitors: 9223372036854775808",
		"Monitors: &private 1", "Monitors: *private", "Monitors: !private 1", "Monitors: !!int 1", "Monitors: null",
		"OSDs: {Count: 1, Count: 1}", "OSDs: {<<: {Count: 1}}", "OSDs: {'<<': {Count: 1}}", "OSDs: {1: private}", "OSDs: {None: TRUE}",
		"Pools: [~]", "---\nVersion: 1", "---", "DefaultCRUSHRoot: 2026-01-01", "DefaultCRUSHRoot: !private secret",
	} {
		_, err := Decode([]byte("Version: 1\n" + bad))
		if !errors.Is(err, ceph.ErrInvalidRequest) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s: %v", bad, err)
		}
	}
	for _, input := range []string{`{Version: 1}`, `{"Version":1,}`, `{"Version":1} # comment`, "Version: 1\n\xff"} {
		if _, err := Decode([]byte(input)); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%q: %v", input, err)
		}
	}
	for style, end := range map[string]string{"|": "\n", "|-": "", "|+": "\n\n"} {
		d, _, err := parse([]byte("Version: 1\r\nDefaultCRUSHRoot: '${ROOT} {{.Name}}'\r\nConfigFiles:\r\n  - Text: " + style + "\r\n      [osd]\r\n      key = value\r\n\r\n"))
		if err != nil || *d.DefaultCRUSHRoot != "${ROOT} {{.Name}}" || *d.ConfigFiles[0].Text != "[osd]\nkey = value"+end {
			t.Errorf("%s: %+v %v", style, d, err)
		}
	}
}

func TestEquivalentDocuments(t *testing.T) {
	for _, name := range []string{"regions", "minimal", "volumes"} {
		want, _, err := parse(example(t, name))
		if err != nil {
			t.Fatal(err)
		}
		want.Version = 0
		for _, suffix := range []string{"json", "yaml"} {
			b, err := os.ReadFile("examples/" + name + ".fixture." + suffix)
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := parse(b)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s.%s: %v, different settings", name, suffix, err)
			}
		}
	}
	clusters := map[string]*ceph.Container{"america": {}, "europe": {}}
	want, err := DecodeMultisite(example(t, "realm"), MultisiteBindings{Clusters: clusters})
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"json", "yaml"} {
		b, err := os.ReadFile("examples/realm.fixture." + suffix)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeMultisite(b, MultisiteBindings{Clusters: clusters})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: different realm: %v", suffix, err)
		}
		if _, err := multisite.Run(t.Context(), "unused", want, got); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("duplicate realm: %v", err)
		}
		if _, err := DecodeMultisite(b, MultisiteBindings{Clusters: map[string]*ceph.Container{"america": clusters["america"], "europe": clusters["america"]}}); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("shared cluster: %v", err)
		}
	}
}

func TestEquivalentRefusals(t *testing.T) {
	for _, spec := range []string{
		`{"OSDs":{"Count":1,"None":true}}`,
		`{"ConfigFiles":[{"Ref":"private"}]}`,
		`{"RGW":[{"TLS":"private"}]}`,
		`{"Customizers":["private"]}`,
		`{"StartupTimeout":"private"}`,
	} {
		_, a := Decode([]byte(`{"apiVersion":"v1","kind":"Cluster","spec":` + spec + `}`))
		_, b := Decode([]byte("apiVersion: v1\nkind: Cluster\nspec: " + spec))
		if !errors.Is(a, ceph.ErrInvalidRequest) || !errors.Is(b, ceph.ErrInvalidRequest) || a.Error() != b.Error() || strings.Contains(a.Error(), "private") {
			t.Errorf("inconsistent or unsafe errors %v / %v", a, b)
		}
	}
}

func TestRejectLeadingBOM(t *testing.T) {
	for _, input := range []string{
		`{"Version":1,}`, `{Version: 1}`, `{'Version': 1}`, `{"Version":1} # comment`,
		`{"Version":1}`, "Version: 1", `{"apiVersion":"v1","kind":"Cluster","spec":{},}`,
	} {
		if _, err := Decode([]byte("\ufeff" + input)); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("accepted BOM before %q: %v", input, err)
		}
	}
}

func TestDiagnosticSourceLocations(t *testing.T) {
	for _, input := range []string{
		"apiVersion: v1\nkind: Cluster\nspec:\n  Monitors: 1\n  private: 2",
		"Version: 1\nOSDs: {Layout: [{private: 2}]}",
	} {
		_, err := Decode([]byte(input))
		if !errors.Is(err, ceph.ErrInvalidRequest) || strings.Contains(err.Error(), "near byte") || strings.Contains(err.Error(), "private") || !strings.Contains(err.Error(), "unknown field") {
			t.Errorf("unsafe or synthetic YAML diagnostic: %v", err)
		}
	}
	for _, input := range []string{
		` {"Version":1,"private":0}`,
		` {"apiVersion":"v1","kind":"Cluster","spec":  {"OSDs":{"Layout":[{"private":0}]}}}`,
		`{"spec":{"private":0},"kind":"Cluster","apiVersion":"v1"}`,
		`{"kind":"Cluster","apiVersion":"v1","spec":{"Monitors":null}}`,
	} {
		_, err := Decode([]byte(input))
		end := strings.Index(input, `"private"`) + len(`"private"`)
		if strings.Contains(input, "null") {
			end = strings.Index(input, "null") + len("null")
		}
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.HasSuffix(err.Error(), fmt.Sprintf("near byte %d", end)) || strings.Contains(err.Error(), "private") {
			t.Errorf("want source byte %d, got %v", end, err)
		}
	}
}

func TestSourceDiagnostics(t *testing.T) {
	for input, want := range map[string]string{
		"apiVersion: v1\nkind: Cluster\nspec:\n  Monitors: 0":            "$.spec.Monitors",
		"Version: 1\nprivate: x":                                         "line 2",
		"apiVersion: v1\nkind: Cluster\nspec: {}\nprivate: x":            "line 4",
		"Version: 1\n\tprivate: x":                                       "line 2",
		"Version: 1\na: private: x":                                      "line 2",
		"Version: 1\na: @private":                                        "line 2",
		"apiVersion: v1\nkind: Cluster\nspec:\n  Customizers: [private]": "$.spec.Customizers[0]",
	} {
		_, err := Decode([]byte(input))
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s: %v", want, err)
		}
	}
	input := "{\"apiVersion\":\"v1\",\"kind\":\"Cluster\",\"spec\":{\"Monitors\":1,,\"private\":2}}"
	_, err := Decode([]byte(input))
	if err == nil || !strings.HasSuffix(err.Error(), fmt.Sprintf("near byte %d", strings.Index(input, ",,")+2)) {
		t.Fatal(err)
	}
}

func TestServiceEnvelopePaths(t *testing.T) {
	bindings := MirrorBindings{Clusters: map[string]*ceph.Container{"a": {}, "b": {}}}
	for kind, tc := range map[string]struct{ spec, path string }{
		"RBDMirror":    {"Source: a, Destination: b, Pool: data, Mode: private", "Mode"},
		"CephFSMirror": {"Source: a, Destination: private", "Destination"},
		"RGWMultisite": {"Pair: {Source: a, Destination: private}", "Pair.Destination"},
	} {
		data := []byte("apiVersion: v1\nkind: " + kind + "\nspec: {" + tc.spec + "}")
		var err error
		switch kind {
		case "RBDMirror":
			_, err = DecodeRBDMirror(data, bindings)
		case "CephFSMirror":
			_, err = DecodeCephFSMirror(data, bindings)
		case "RGWMultisite":
			_, err = DecodeMultisite(data, MultisiteBindings{Clusters: bindings.Clusters})
		}
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$.spec."+tc.path) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s: %v", kind, err)
		}
	}
}

func TestYAMLErrorLines(t *testing.T) {
	const prefix = "apiVersion: v1\nkind: Cluster\nspec:\n"
	for _, tc := range []struct{ name, input, want string }{
		{"stray delimiter", prefix + "  Monitors: 1\n  Managers: ]", "line 5"},
		{"bad indent", prefix + "  Monitors: 1\n Managers: 2", "line 5"},
		{"tab indent", prefix + "  Monitors: 1\n\tManagers: 2", "line 5"},
		{"block mapping", prefix + "  Monitors: 1\n  - private", "line 4"},
		{"flow mapping", prefix + "  Managers: {Count: 1\n    None: true}", "line 4"},
		{"alias", prefix + "  Monitors: 1\n  Managers: *private", "invalid YAML"},
		{"scanner", prefix + "  Monitors: 1\n  Managers: @private", "line 5"},
		{"colon", prefix + "  Monitors: 1\n  Managers: private: x", "line 5"},
		{"tab after blank", prefix + "  Monitors: 1\n\n \tManagers: private", "line 6"},
		{"block scalar tab", prefix + "  DefaultCRUSHRoot: |\n    private\n\tprivate", "line 6"},
		{"CRLF", strings.ReplaceAll(prefix+"  Monitors: 1\n\n\tManagers: private", "\n", "\r\n"), "line 6"},
		{"quoted scalar", prefix + "  Monitors: 1\n  Managers: \"private", "line 5"},
		{"flow sequence", prefix + "  Pools: [a,\n    b }", "line 4"},
		{"second document", "Version: 1\n---\nMonitors: ]", "line 3"},
		{"second document alias", "Version: 1\n---\nMonitors: *private", "invalid YAML"},
		{"first line without mark", "Monitors: @private", "invalid YAML"},
		{"unknown tag", prefix + "  Monitors: 1\n  Managers: !private!x value", "line 5"},
		{"unpositioned reader", prefix + "  Monitors: 1\n  Managers: \x01private", "invalid YAML"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Decode([]byte(tc.input))
			if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.HasSuffix(err.Error(), tc.want) || strings.Contains(err.Error(), "private") {
				t.Errorf("want %s, got %v", tc.want, err)
			}
		})
	}
}
