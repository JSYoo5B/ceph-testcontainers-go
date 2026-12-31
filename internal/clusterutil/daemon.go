package clusterutil

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode"
)

// ValidateImageReference is the one validation of an image reference: every
// image field of ceph.ImageSet, ImageOptions, ZoneConfig, ClockConfig,
// DaemonOptions and OSDOptions and of cephfs.MDSOptions passes it before Run
// or the operation creates anything. A reference with whitespace or a control
// character is not a valid Docker reference and would fail only after networks
// exist. Each caller names the image in its error.
func ValidateImageReference(image string) error {
	if image == "" {
		return errors.New("image reference must not be empty")
	}
	if strings.ContainsFunc(image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return errors.New("image reference must not contain whitespace or control characters")
	}
	return nil
}

var daemonVersionPattern = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)(?:-\S+)?$`)

// ParseDaemonVersion decodes the output of a daemon's admin socket "version"
// command, {"version":"20.2.4","release":"tentacle","release_type":"stable"},
// and returns the release as major.minor.patch, the form CephVersion uses. A
// missing, null, non-string or unrecognized "version" is an error: it never
// becomes an empty or defaulted release.
func ParseDaemonVersion(output []byte) (string, error) {
	var reply map[string]json.RawMessage
	decoder := json.NewDecoder(bytes.NewReader(output))
	if err := decoder.Decode(&reply); err != nil || reply == nil {
		return "", errors.New("daemon version reply is not a JSON object")
	}
	// Require end of input: More would accept a stray closing delimiter.
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return "", errors.New("daemon version reply has trailing data")
	}
	raw, ok := reply["version"]
	if !ok {
		return "", errors.New("daemon version reply has no version")
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return "", errors.New("daemon version reply version is not a string")
	}
	match := daemonVersionPattern.FindStringSubmatch(text)
	if match == nil {
		return "", fmt.Errorf("unrecognized daemon version %q", text)
	}
	return match[1] + "." + match[2] + "." + match[3], nil
}
