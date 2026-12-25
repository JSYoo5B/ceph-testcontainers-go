//go:build all || integration

package harness

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
)

// Helpers for client processes that tests start in the background and that
// run in separate CI batches.

// WaitClientFile waits for a file the client process writes and reports the
// process log if it never appears.
func WaitClientFile(t *testing.T, ctx context.Context, client testcontainers.Container, path, log string) string {
	t.Helper()
	seen, err := Observe(ctx, 2*time.Minute, 15*time.Second, time.Second, func(probe context.Context) (string, bool, error) {
		code, out, err := SessionExec(probe, client, "cat", path)
		return strings.TrimSpace(out), code == 0, err
	})
	if err != nil {
		if ctx.Err() != nil {
			t.Fatalf("waiting for %s: %v", path, ctx.Err())
		}
		logCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, output, logErr := SessionExec(logCtx, client, "cat", log)
		t.Fatalf("waiting for %s: %v; client log: %s (%v)", path, err, output, logErr)
	}
	return seen.Value
}

func SessionExec(ctx context.Context, ctr testcontainers.Container, args ...string) (int, string, error) {
	code, out, err := execContainer(ctx, ctr, 4*time.Minute, true, args...)
	return code, string(out), err
}

// LastLine returns the final line a client script printed, after any log noise.
func LastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}

// LastJSONLine returns the last line that holds a JSON object. Native client
// libraries log to stderr, which the combined output interleaves before and
// after the result, for example while shutting down.
func LastJSONLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	for index := len(lines) - 1; index >= 0; index-- {
		if line := strings.TrimSpace(lines[index]); strings.HasPrefix(line, "{") {
			return line
		}
	}
	return ""
}

// execContainer preserves interleaving for combined output. JSON readers
// request stdout alone so a warning on stderr cannot change the document.
func execContainer(ctx context.Context, ctr testcontainers.Container, bound time.Duration, combined bool, args ...string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	code, reader, err := ctr.Exec(ctx, args)
	if err != nil {
		return code, nil, fmt.Errorf("exec %q: %w", args, err)
	}
	if reader == nil {
		return code, nil, fmt.Errorf("exec %q returned no output reader", args)
	}
	var out, stderr bytes.Buffer
	dst := &stderr
	if combined {
		dst = &out
	}
	_, err = stdcopy.StdCopy(&out, dst, reader)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return code, out.Bytes(), fmt.Errorf("read %q: %w", args, err)
	}
	if code != 0 && !combined {
		out.Write(stderr.Bytes())
	}
	return code, out.Bytes(), nil
}

func checkedExec(ctx context.Context, ctr testcontainers.Container, combined bool, args ...string) ([]byte, error) {
	code, data, err := execContainer(ctx, ctr, 4*time.Minute, combined, args...)
	if err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, fmt.Errorf("%q exited %d: %s", args, code, data)
	}
	return data, nil
}

func mustExec(t *testing.T, ctx context.Context, ctr testcontainers.Container, bound time.Duration, args ...string) []byte {
	t.Helper()
	code, data, err := execContainer(ctx, ctr, bound, false, args...)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("%q exited %d: %s", args, code, data)
	}
	return data
}
