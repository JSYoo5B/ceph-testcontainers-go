package netem

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestRunScriptRequiresCompleteExecutionBeforeImageClassification(t *testing.T) {
	valid := []byte(`{"missing":[],"broken":[]}`)
	for _, tc := range []struct {
		name    string
		run     supervised.Report
		missing bool
	}{
		{"killed", supervised.Report{ExitCode: 137}, false},
		{"killed after output", supervised.Report{ExitCode: 137, Stdout: valid}, false},
		{"script error", supervised.Report{ExitCode: 1, Stderr: []byte("unparsable diagnostic")}, false},
		{"malformed", supervised.Report{Stdout: []byte("invalid JSON")}, false},
		{"incomplete", supervised.Report{Stdout: []byte(`{}`)}, false},
		{"truncated stdout", supervised.Report{Stdout: valid, StdoutTruncated: true}, false},
		{"truncated stderr", supervised.Report{Stdout: valid, StderrTruncated: true}, false},
		{"timed out", supervised.Report{TimedOut: true}, false},
		{"missing interpreter", supervised.Report{ExitCode: 127}, true},
		{"missing tool", supervised.Report{Stdout: []byte(`{"missing":["tc"]}`)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report, err := RunScript(t.Context(), func(context.Context, string, ...string) (supervised.Report, error) {
				return tc.run, nil
			}, "image probe", "image")
			if err == nil {
				err = report.CheckImage()
			}
			if err == nil || errors.Is(err, ErrImageUnsupported) != tc.missing {
				t.Fatalf("image evidence: report=%+v err=%v missing=%t", report, err, tc.missing)
			}
		})
	}
}
