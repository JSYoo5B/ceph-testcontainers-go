//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// runtimeLogContainer models Docker exposing a completed operation's log in
// a later snapshot. It does not simulate the Ceph fault or its client result.
type runtimeLogContainer struct {
	testcontainers.Container
	snapshots []string
	readErr   error
	reads     int
}

func (c *runtimeLogContainer) Logs(context.Context) (io.ReadCloser, error) {
	c.reads++
	if c.readErr != nil {
		return nil, c.readErr
	}
	return io.NopCloser(strings.NewReader(c.snapshots[min(c.reads-1, len(c.snapshots)-1)])), nil
}

func TestOSDRuntimeLogWaitsForDelayedEvidence(t *testing.T) {
	const prefix, needle = "before the copy\n", "injecting copyfrom failure"
	logs := &runtimeLogContainer{snapshots: []string{prefix, prefix + needle}}
	seen, err := observeOSDLog(t.Context(), &ceph.OSDContainer{Container: logs}, len(prefix), needle)
	if err != nil || seen.Attempts != 2 || logs.reads != 2 || seen.Value != len(needle) {
		t.Fatalf("delayed evidence: %+v, reads=%d, err=%v", seen, logs.reads, err)
	}
}

func TestOSDRuntimeLogRejectsOldOrAbsentEvidence(t *testing.T) {
	const needle = "injecting copyfrom failure"
	for _, prefix := range []string{needle + "\n", "unrelated log\n"} {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		logs := &runtimeLogContainer{snapshots: []string{prefix + "new unrelated log\n"}}
		seen, err := observeOSDLog(ctx, &ceph.OSDContainer{Container: logs}, len(prefix), needle)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || seen.Attempts != 1 {
			t.Fatalf("stale/absent evidence accepted: %+v, %v", seen, err)
		}
	}
}

func TestOSDRuntimeLogStopsOnReadFailureOrTruncation(t *testing.T) {
	failure := errors.New("Docker log unavailable")
	for name, logs := range map[string]*runtimeLogContainer{
		"read failure": {readErr: failure},
		"truncation":   {snapshots: []string{"short"}},
	} {
		seen, err := observeOSDLog(t.Context(), &ceph.OSDContainer{Container: logs}, 20, "needle")
		if err == nil || seen.Attempts != 1 || logs.reads != 1 {
			t.Fatalf("%s was retried or accepted: %+v, reads=%d, err=%v", name, seen, logs.reads, err)
		}
		if name == "read failure" && !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if name == "truncation" && !strings.Contains(err.Error(), "log shrank") {
			t.Fatal(err)
		}
	}
}
