//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestExternalPurgeSafety(t *testing.T) {
	busy := &ceph.NativeFailure{Program: "ceph", ExitCode: 16, Errno: "EBUSY", Reason: "one PG still mapped"}
	first := &ceph.NativeFailure{Program: "ceph", ExitCode: 16, Errno: "EBUSY", Reason: "two PGs still mapped"}
	unrelated := &ceph.NativeFailure{Program: "ceph", ExitCode: 16}
	for _, tc := range []struct {
		name   string
		next   error
		cancel bool
		want   error
	}{
		{name: "converges"},
		{name: "still mapped", next: busy, want: context.DeadlineExceeded},
		{name: "unrelated failure", next: unrelated, want: unrelated},
		{name: "canceled during retry", cancel: true, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				calls, stops := 0, 0
				command := func(check context.Context, args ...string) ([]byte, error) {
					if !slices.Equal(args, []string{"osd", "safe-to-destroy", "7"}) || check.Err() != nil {
						t.Fatalf("unexpected probe %q with context error %v", args, check.Err())
					}
					calls++
					if calls == 1 {
						return nil, first
					}
					if calls == 2 && time.Since(start) != 500*time.Millisecond {
						t.Fatalf("second probe after %s", time.Since(start))
					}
					if tc.cancel {
						cancel()
					}
					return nil, tc.next
				}
				err := stopOSDForExternalPurge(ctx, "7", command, func(context.Context, *time.Duration) error {
					stops++
					return nil
				})
				if !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
				if tc.want == nil {
					if stops != 1 || calls != 2 {
						t.Fatalf("got %d probes and %d stops", calls, stops)
					}
					return
				}
				if stops != 0 {
					t.Fatal("stopped without a positive safety decision")
				}
				if tc.cancel && !errors.Is(err, first) {
					t.Fatalf("lost the last refusal on cancellation: %v", err)
				}
				if tc.next == busy {
					if !errors.Is(err, busy) || time.Since(start) != 30*time.Second {
						t.Fatalf("lost the refusal or deadline after %s: %v", time.Since(start), err)
					}
				} else if calls != 2 {
					t.Fatalf("continued after terminal error: %d probes", calls)
				}
			})
		})
	}
}
