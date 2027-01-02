package clustertest

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

// failureRecorder is the testing.TB of a check that is expected to fail.
type failureRecorder struct {
	testing.TB
	failure string
}

func (*failureRecorder) Helper() {}

func (r *failureRecorder) Error(args ...any) { r.failure += fmt.Sprintln(args...) }

func (r *failureRecorder) Fatal(args ...any) {
	r.Error(args...)
	runtime.Goexit()
}

func (r *failureRecorder) Fatalf(format string, args ...any) { r.Fatal(fmt.Sprintf(format, args...)) }

func TestAssertContextLockQueuedRejectsOperationsThatIgnoreTheirCaller(t *testing.T) {
	for name, tc := range map[string]struct {
		operation func(ctx context.Context, mutex *sync.Mutex) error
		want      string
	}{
		"queued": {func(ctx context.Context, mutex *sync.Mutex) error { return clusterutil.LockMutex(ctx, mutex) }, ""},
		"queued under a timeout of its own": {func(ctx context.Context, mutex *sync.Mutex) error {
			ctx, cancel := context.WithTimeout(ctx, time.Hour)
			defer cancel()
			return fmt.Errorf("operation: %w", clusterutil.LockMutex(ctx, mutex))
		}, ""},
		"plain Lock": {func(_ context.Context, mutex *sync.Mutex) error {
			mutex.Lock()
			defer mutex.Unlock()
			return nil
		}, "did not queue"},
		"no lock": {func(context.Context, *sync.Mutex) error { return nil }, "before it queued"},
		"only its own timeout": {func(ctx context.Context, mutex *sync.Mutex) error {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 50*time.Millisecond)
			defer cancel()
			return clusterutil.LockMutex(ctx, mutex)
		}, "want caller deadline"},
		"caller ignored": {func(ctx context.Context, mutex *sync.Mutex) error {
			if err := clusterutil.LockMutex(context.WithoutCancel(ctx), mutex); err != nil {
				return err
			}
			mutex.Unlock()
			return ctx.Err()
		}, "ignored its caller's deadline"},
		"waiter left behind": {func(ctx context.Context, mutex *sync.Mutex) error {
			go func() {
				if clusterutil.LockMutex(context.WithoutCancel(ctx), mutex) == nil {
					mutex.Unlock()
				}
			}()
			<-ctx.Done()
			return ctx.Err()
		}, "left 1 waiters"},
	} {
		t.Run(name, func(t *testing.T) {
			// A short limit only makes the rejected operations fail sooner.
			limit := 200 * time.Millisecond
			if tc.want == "" {
				limit = lockQueueLimit
			}
			recorder := &failureRecorder{TB: t}
			var mutex sync.Mutex
			done := make(chan struct{})
			go func() {
				defer close(done)
				assertContextLockQueued(recorder, &mutex, limit, func(ctx context.Context) error { return tc.operation(ctx, &mutex) })
			}()
			<-done
			if (recorder.failure == "") != (tc.want == "") || !strings.Contains(recorder.failure, tc.want) {
				t.Fatalf("failure %q, want %q", recorder.failure, tc.want)
			}
		})
	}
}
