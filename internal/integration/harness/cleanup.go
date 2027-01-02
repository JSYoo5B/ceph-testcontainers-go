package harness

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

// cleanupDiagnosticsTimeout bounds all failure diagnostics of one cleanup.
const cleanupDiagnosticsTimeout = time.Minute

// ReleaseAfterDiagnostics is the body of a fixture cleanup. When t failed it
// runs diagnose (state, logs and native reads of the failed fixture) under a
// bounded context of its own, and then release (Terminate, Remove, Restore)
// under a fresh context of releaseTimeout. A diagnostic read that Docker
// stalls until its deadline therefore cannot hand release an expired context
// and leave the fixture behind. release also runs if diagnose calls Fatal or
// Goexit, and reports its own errors.
func ReleaseAfterDiagnostics(t testing.TB, releaseTimeout time.Duration, diagnose, release func(context.Context)) {
	t.Helper()
	releaseAfterDiagnostics(t.Failed(), cleanupDiagnosticsTimeout, releaseTimeout, diagnose, release)
}

func releaseAfterDiagnostics(failed bool, diagnosticsTimeout, releaseTimeout time.Duration, diagnose, release func(context.Context)) {
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		release(ctx)
	}()
	if failed && diagnose != nil {
		ctx, cancel := context.WithTimeout(context.Background(), diagnosticsTimeout)
		defer cancel()
		diagnose(ctx)
	}
}

// undoTimeout bounds each restore or termination of the functions below.
const undoTimeout = 2 * time.Minute

// Undo runs undo now, under a context of its own that ends after two minutes,
// also when the context of the test has expired. An error fails the test with
// what in front and does not stop the other cleanups.
func Undo(t testing.TB, what string, undo func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), undoTimeout)
	defer cancel()
	if err := undo(ctx); err != nil {
		t.Errorf("%s: %v", what, err)
	}
}

// UndoOnCleanup registers Undo as a cleanup.
func UndoOnCleanup(t testing.TB, what string, undo func(context.Context) error) {
	t.Helper()
	t.Cleanup(func() { Undo(t, what, undo) })
}

type restorable interface {
	comparable
	Restore(context.Context) error
}

// Restore restores handle now as Undo does. It does nothing for a nil handle:
// the change was refused, and its own error says why.
func Restore[H restorable](t testing.TB, what string, handle H) {
	t.Helper()
	var none H
	if handle != none {
		Undo(t, "restore "+what, handle.Restore)
	}
}

// RestoreOnCleanup registers Restore as a cleanup. Call it before checking the
// error that came with handle, because a failed change can return a handle
// that still has to be restored.
func RestoreOnCleanup[H restorable](t testing.TB, what string, handle H) {
	t.Helper()
	t.Cleanup(func() { Restore(t, what, handle) })
}

type terminable interface {
	comparable
	Terminate(context.Context, ...testcontainers.TerminateOption) error
}

// Terminate terminates fixture now as Undo does. It does nothing for a nil
// fixture.
func Terminate[F terminable](t testing.TB, what string, fixture F) {
	t.Helper()
	var none F
	if fixture != none {
		Undo(t, "terminate "+what, func(ctx context.Context) error { return fixture.Terminate(ctx) })
	}
}

// TerminateOnCleanup registers Terminate as a cleanup. Call it before checking
// the error that came with fixture.
func TerminateOnCleanup[F terminable](t testing.TB, what string, fixture F) {
	t.Helper()
	t.Cleanup(func() { Terminate(t, what, fixture) })
}
