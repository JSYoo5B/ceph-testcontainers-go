package clusterutil_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

func TestPollRejectsCanceledObservation(t *testing.T) {
	for _, phase := range []string{"before", "after-ready", "after-not-ready", "after-error"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if phase == "before" {
				cancel()
			}
			calls := 0
			cause := errors.New("last native observation failed")
			err := clusterutil.Poll(ctx, func() (bool, error) {
				calls++
				cancel()
				if phase == "after-error" {
					return true, cause
				}
				return phase != "after-not-ready", nil
			})
			if err == nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled observation published success: %v", err)
			}
			wantCalls := 1
			if phase == "before" {
				wantCalls = 0
			}
			if calls != wantCalls {
				t.Fatalf("canceled callback count=%d want=%d", calls, wantCalls)
			}
			if phase == "after-error" && !errors.Is(err, cause) {
				t.Fatalf("lost last observation cause: %v", err)
			}
		})
	}
}

func TestPollRetainsLatestCauseAndTransientSuccess(t *testing.T) {
	t.Run("latest", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first, latest := errors.New("first failure"), errors.New("latest failure")
		calls := 0
		err := clusterutil.Poll(ctx, func() (bool, error) {
			calls++
			if calls == 1 {
				return false, first
			}
			cancel()
			return false, latest
		})
		if !errors.Is(err, context.Canceled) || !errors.Is(err, latest) || errors.Is(err, first) || calls != 2 {
			t.Fatalf("last cause/callback count changed: %v calls=%d", err, calls)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		// The deadline passes during the first observation rather than after a
		// wall-clock interval that a slow (race-instrumented) run can spend
		// before poll observes at all.
		ctx := clustertest.NewSignalDeadline(t.Context())
		cause := errors.New("native observation before timeout")
		calls := 0
		err := clusterutil.Poll(ctx, func() (bool, error) { calls++; ctx.Expire(); return false, cause })
		if err == nil || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, cause) || calls != 1 {
			t.Fatalf("deadline lost prior observation: %v calls=%d", err, calls)
		}
	})
	t.Run("interrupted", func(t *testing.T) {
		// The deadline passes inside the second check, as when a check starts
		// at the deadline and ends before it observes anything.
		ctx := clustertest.NewSignalDeadline(t.Context())
		cause, interrupted := errors.New("native observation before timeout"), errors.New("interrupted check")
		calls := 0
		err := clusterutil.Poll(ctx, func() (bool, error) {
			calls++
			if calls == 1 {
				return false, cause
			}
			ctx.Expire()
			return false, errors.Join(interrupted, ctx.Err())
		})
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, cause) || errors.Is(err, interrupted) || calls != 2 {
			t.Fatalf("interrupted check replaced the earlier failure: %v calls=%d", err, calls)
		}
	})
	t.Run("only check interrupted", func(t *testing.T) {
		ctx := clustertest.NewSignalDeadline(t.Context())
		interrupted := errors.New("interrupted check")
		calls := 0
		err := clusterutil.Poll(ctx, func() (bool, error) {
			calls++
			ctx.Expire()
			return false, errors.Join(interrupted, ctx.Err())
		})
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, interrupted) || calls != 1 {
			t.Fatalf("the error of the only check was lost: %v calls=%d", err, calls)
		}
	})
	t.Run("transient", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		calls := 0
		err := clusterutil.Poll(ctx, func() (bool, error) {
			calls++
			if calls == 1 {
				return false, errors.New("transient")
			}
			return true, nil
		})
		if err != nil || calls != 2 {
			t.Fatalf("transient convergence failed: %v calls=%d", err, calls)
		}
	})
}
