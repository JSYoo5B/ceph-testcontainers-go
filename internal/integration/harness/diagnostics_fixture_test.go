//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package harness

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestPoolQuotaRequiresSuccessfulDetail(t *testing.T) {
	for _, tc := range []struct {
		detail, limit string
		code          int
	}{
		{"return 23", "0", 23},
		{"return 23", "1", 23},
		{"echo \"pool 1 'other' flags full\"", "0", 1},
		{"echo \"pool 1 'target' flags hashpspool\"", "0", 0},
		{"echo \"pool 1 'target' flags hashpspool,full\"", "1", 0},
	} {
		// Limit a wrong result to one poll. Simulate only set-quota and ls detail.
		script := `seq() { echo 1; }
sleep() { :; }
ceph() {
    if [ "$3" = set-quota ]; then return 0; fi
    ` + tc.detail + `
}
` + poolQuotaScript
		if code, _, stderr, _ := runShellScript(t, script, "target", tc.limit); code != tc.code {
			t.Errorf("detail %q, quota %s: exit %d, want %d: %s", tc.detail, tc.limit, code, tc.code, stderr)
		}
	}
}

func TestCommandOutputExcludesWarnings(t *testing.T) {
	const doc = `{"ready":true}`
	args := []string{"sh", "-c", `echo warning >&2; printf '%s' "$1"`, "sh", doc}
	client := localShellContainer{}
	if got := ExecOutput(t, t.Context(), client, args...); got != doc {
		t.Errorf("exec output %q", got)
	}
	// A failure still needs its stderr diagnostic.
	code, output, err := execContainer(t.Context(), client, time.Second, false, "sh", "-c", "echo refused >&2; exit 2")
	if err != nil || code != 2 || string(output) != "refused\n" {
		t.Fatalf("failed command: exit %d, output %q, error %v", code, output, err)
	}
}

type closeFailure struct{ io.Reader }

func (closeFailure) Close() error { return io.ErrClosedPipe }

func TestDiagnosticLogTail(t *testing.T) {
	redact := func(s string) string { return strings.ReplaceAll(s, "secret", "[redacted]") }
	input := "secret\n" + strings.Repeat("x", logTailLimit-12) + "\nsecret\n"
	got, err := readLogTail(t.Context(), io.NopCloser(strings.NewReader(input)), redact)
	if err != nil || len(got) > logTailLimit || strings.Contains(got, "ret") || !strings.HasSuffix(got, "[redacted]\n") {
		t.Fatalf("clipped log length %d, error %v", len(got), err)
	}
	partial := func() io.ReadCloser {
		return closeFailure{io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(io.ErrUnexpectedEOF))}
	}
	got, err = readLogTail(t.Context(), partial(), nil)
	if got != "partial" || !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("partial read %q, error %v", got, err)
	}
	if got, err = readLogTail(t.Context(), partial(), redact); got != "" || err == nil {
		t.Fatalf("sensitive partial log %q, error %v", got, err)
	}
}
