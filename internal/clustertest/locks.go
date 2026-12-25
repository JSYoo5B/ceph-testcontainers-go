package clustertest

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

// AssertContextLockQueued holds mutex and checks that operation returns its
// own short deadline without taking or releasing the busy gate, and that no
// goroutine it started still waits to take the gate once it is free.
//
//testdouble:shared-assertion
func AssertContextLockQueued(t testing.TB, mutex *sync.Mutex, operation func(context.Context) error) {
	t.Helper()
	mutex.Lock()
	release := GateRelease(t, mutex.Unlock, mutex.TryLock, mutex.Unlock)
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- operation(ctx) }()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("queued operation returned %v; want caller deadline", err)
		}
	case <-time.After(500 * time.Millisecond):
		release()
		// Join the released operation before failing; its result is not
		// the subject of this failure.
		select {
		case _ = <-result:
		case <-time.After(time.Second):
		}
		t.Fatal("queued operation ignored its short caller deadline")
	}
	release()
	// A waiter left behind would take the free gate within a poll or two.
	for deadline := time.Now().Add(50 * time.Millisecond); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if !mutex.TryLock() {
			t.Fatal("a canceled caller left a goroutine that took the free fixture gate")
		}
		mutex.Unlock()
	}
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
