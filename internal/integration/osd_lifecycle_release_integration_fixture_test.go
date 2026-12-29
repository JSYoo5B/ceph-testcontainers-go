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
		expire bool
		want   error
	}{
		{name: "converges"},
		{name: "still mapped", next: busy, want: context.DeadlineExceeded},
		{name: "deadline during probe", next: busy, expire: true, want: context.DeadlineExceeded},
		{name: "unrelated failure", next: unrelated, want: unrelated},
		{name: "canceled during retry", cancel: true, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				calls, stops := 0, 0
				var sawExpiry bool
				command := func(check context.Context, args ...string) ([]byte, error) {
					if !slices.Equal(args, []string{"osd", "safe-to-destroy", "7"}) || sawExpiry {
						t.Fatalf("unexpected probe %q after %s", args, time.Since(start))
					}
					if deadline, ok := check.Deadline(); !ok || !deadline.Equal(start.Add(30*time.Second)) {
						t.Fatalf("unexpected probe deadline %v", deadline)
					}
					// After two distinct refusals, let the deadline fire between
					// the loop's context check and the probe's first read of Err.
					if tc.expire && calls == 2 {
						<-check.Done()
					}
					// The final retry and the deadline can also fire together.
					if err := check.Err(); err != nil {
						if tc.next != busy || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 30*time.Second {
							t.Fatalf("unexpected probe error after %s: %v", time.Since(start), err)
						}
						sawExpiry = true
						return nil, err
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
					if tc.expire && !sawExpiry {
						t.Fatal("probe did not observe the deadline")
					}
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
