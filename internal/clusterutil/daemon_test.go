package clusterutil

import (
	"strings"
	"testing"
)

func TestParseDaemonVersion(t *testing.T) {
	for name, test := range map[string]struct {
		in, want string
	}{
		"release":         {`{"version":"20.2.4","release":"tentacle","release_type":"stable"}`, "20.2.4"},
		"squid":           {`{"version":"19.2.5","release":"squid","release_type":"stable"}` + "\n", "19.2.5"},
		"dev suffix":      {`{"version":"20.3.0-123-gabcdef","release":"tentacle","release_type":"dev"}`, "20.3.0"},
		"only fields":     {`{"version":"18.2.7"}`, "18.2.7"},
		"whitespace tail": {"{\"version\":\"20.2.4\"} \n\t ", "20.2.4"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := ParseDaemonVersion([]byte(test.in))
			if err != nil || got != test.want {
				t.Fatalf("%q %v", got, err)
			}
		})
	}
	for name, in := range map[string]string{
		"empty output":      ``,
		"not JSON":          `ceph version 20.2.4 (abc) tentacle (stable)`,
		"array":             `["20.2.4"]`,
		"null document":     `null`,
		"missing version":   `{"release":"tentacle"}`,
		"null version":      `{"version":null}`,
		"numeric version":   `{"version":20}`,
		"empty version":     `{"version":""}`,
		"two components":    `{"version":"20.2"}`,
		"padded version":    `{"version":" 20.2.4"}`,
		"object version":    `{"version":{"v":"20.2.4"}}`,
		"trailing document": `{"version":"20.2.4"}{"version":"19.2.5"}`,
		"closing bracket":   `{"version":"20.2.4"}]`,
		"extra brace":       `{"version":"20.2.4"}}`,
		"trailing garbage":  `{"version":"20.2.4"} x`,
		"trailing scalar":   `{"version":"20.2.4"} 1`,
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := ParseDaemonVersion([]byte(in)); err == nil || got != "" {
				t.Fatalf("accepted %q as %q", in, got)
			}
		})
	}
}

func TestValidateImageReference(t *testing.T) {
	for _, image := range []string{
		"quay.io/ceph/ceph:v20.2.4",
		"localhost:5000/ceph",
		"ceph@sha256:" + strings.Repeat("a", 64),
	} {
		if err := ValidateImageReference(image); err != nil {
			t.Errorf("%q refused: %v", image, err)
		}
	}
	for _, image := range []string{"", " ", "ceph ceph", " ceph", "ceph\n", "ceph\tceph", "ceph\x00", "ceph\u00a0"} {
		if err := ValidateImageReference(image); err == nil {
			t.Errorf("%q accepted", image)
		}
	}
}
