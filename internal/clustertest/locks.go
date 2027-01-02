package clustertest

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// NativeCallCounter counts native calls a queued operation must not make.
//
//testdouble:shared-double
type NativeCallCounter struct {
	testcontainers.Container
	Execs, Stops, Terminations atomic.Int32
}

func (runtime *NativeCallCounter) GetContainerID() string { return "context-lock-runtime" }

func (runtime *NativeCallCounter) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	runtime.Execs.Add(1)
	return 1, nil, errors.New("unexpected native command while queued")
}

func (runtime *NativeCallCounter) Stop(context.Context, *time.Duration) error {
	runtime.Stops.Add(1)
	return nil
}

func (runtime *NativeCallCounter) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime.Terminations.Add(1)
	return nil
}

// GateRelease returns an idempotent check and release for a gate the test
// holds exclusively. If the probe succeeds, only its acquisition remains.
// Report the lost gate without interrupting worker cleanup.
//
//testdouble:shared-assertion
func GateRelease(t testing.TB, unlock func(), try func() bool, releaseProbe func()) func() {
	return sync.OnceFunc(func() {
		if try() {
			releaseProbe()
			t.Error("waiter released the busy fixture gate")
			return
		}
		unlock()
	})
}

// lockQueueLimit ends a check of AssertContextLockQueued that hangs. A correct
// operation takes far less, also on a busy runner.
const lockQueueLimit = 5 * time.Second

// errQueuedDeadline is the error of a queuedDeadline. It matches
// context.DeadlineExceeded, and tells the caller's deadline apart from a
// timeout that the operation set itself.
var errQueuedDeadline error = queuedDeadlineError{}

type queuedDeadlineError struct{}

func (queuedDeadlineError) Error() string        { return "the caller's deadline passed while queued" }
func (queuedDeadlineError) Is(target error) bool { return target == context.DeadlineExceeded }

// queuedDeadline is a SignalDeadline that reports errQueuedDeadline, as do the
// contexts derived from it.
type queuedDeadline struct{ *SignalDeadline }

func (d queuedDeadline) Err() error {
	if d.SignalDeadline.Err() != nil {
		return errQueuedDeadline
	}
	return nil
}

// AssertContextLockQueued holds mutex and checks that operation queues for it
// in clusterutil.LockMutex, returns the error of its caller's deadline once
// that passes, without taking or releasing the busy gate, and leaves no waiter
// behind. An operation that waits in a plain Lock, or that ends only by a
// timeout of its own, fails.
//
// Do not call it in a synctest bubble: an operation that waits in a plain Lock
// would stop the fake clock instead of failing.
//
//testdouble:shared-assertion
func AssertContextLockQueued(t testing.TB, mutex *sync.Mutex, operation func(context.Context) error) {
	t.Helper()
	assertContextLockQueued(t, mutex, lockQueueLimit, operation)
}

func assertContextLockQueued(t testing.TB, mutex *sync.Mutex, limit time.Duration, operation func(context.Context) error) {
	t.Helper()
	mutex.Lock()
	release := GateRelease(t, mutex.Unlock, mutex.TryLock, mutex.Unlock)
	defer release()
	ctx := queuedDeadline{NewSignalDeadline(t.Context())}
	// An operation that fails the check is released and joined, so that it
	// does not run on into the next test.
	result := make(chan error, 1)
	fail := func(format string, args ...any) {
		t.Helper()
		ctx.Expire()
		release()
		select {
		case _ = <-result:
		case <-time.After(limit):
		}
		t.Fatalf(format, args...)
	}
	go func() { result <- operation(ctx) }()
	for until := time.Now().Add(limit); clusterutil.LockWaiters(mutex) != 1; time.Sleep(time.Millisecond) {
		select {
		case err := <-result:
			t.Fatalf("the operation returned %v before it queued for the busy gate", err)
		default:
		}
		if time.Now().After(until) {
			fail("the operation did not queue for the busy gate in clusterutil.LockMutex")
		}
	}
	ctx.Expire()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errQueuedDeadline) {
			t.Fatalf("queued operation returned %v; want caller deadline", err)
		}
	case <-time.After(limit):
		fail("queued operation ignored its caller's deadline")
	}
	if n := clusterutil.LockWaiters(mutex); n != 0 {
		t.Fatalf("the canceled operation left %d waiters for the gate", n)
	}
	release()
	if !mutex.TryLock() {
		t.Fatal("a canceled caller left a goroutine that took the free fixture gate")
	}
	mutex.Unlock()
}

// ControlQueryCounter counts control queries that admission must not reach.
//
//testdouble:shared-double
type ControlQueryCounter struct {
	testcontainers.Container
	Calls *atomic.Int32
}

func (c *ControlQueryCounter) GetContainerID() string {
	c.Calls.Add(1)
	return "unexpected-control-query"
}

// TerminateRecorder records Terminate calls and returns Err.
//
//testdouble:shared-double
type TerminateRecorder struct {
	testcontainers.Container
	Calls int
	Err   error
}

func (c *TerminateRecorder) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	c.Calls++
	return c.Err
}
