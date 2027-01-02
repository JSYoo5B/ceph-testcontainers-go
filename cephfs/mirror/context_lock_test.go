package mirror

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

func TestSerializedMirrorMutationQueuedDeadline(t *testing.T) {
	probe := &clustertest.NativeCallCounter{}
	daemon := &Daemon{Container: probe, DaemonName: "a"}
	m := &Container{Container: daemon, roster: cephFSDaemonRoster{daemons: []*Daemon{daemon}, initial: daemon}}
	daemon.owner = m
	operations := map[string]func(context.Context) error{
		"AddDaemon":            func(ctx context.Context) error { _, err := m.AddDaemon(ctx, "queued"); return err },
		"Remove":               func(ctx context.Context) error { return daemon.Remove(ctx) },
		"AttachManagers":       m.AttachManagers,
		"AddDirectory":         func(ctx context.Context) error { return m.AddDirectory(ctx, "/queued") },
		"RemoveDirectory":      func(ctx context.Context) error { return m.RemoveDirectory(ctx, "/queued") },
		"RebalanceDirectories": m.RebalanceDirectories,
		"PeerIDs":              func(ctx context.Context) error { _, err := m.PeerIDs(ctx); return err },
		"RemovePeer":           func(ctx context.Context) error { return m.RemovePeer(ctx, "e8dded8c-93a6-4c12-ab99-5b429cdba6c5") },
		"RebootstrapPeer":      func(ctx context.Context) error { _, err := m.RebootstrapPeer(ctx); return err },
		"InterruptPeerLink":    func(ctx context.Context) error { _, err := daemon.InterruptPeerLink(ctx); return err },
		"Terminate":            func(ctx context.Context) error { return m.Terminate(ctx) },
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			clustertest.AssertContextLockQueued(t, &m.mu, operation)
			if probe.Execs.Load() != 0 || probe.Stops.Load() != 0 || probe.Terminations.Load() != 0 || m.closed || daemon.removed {
				t.Fatal("queued caller changed native runtime, membership or fixture lifecycle")
			}
		})
	}
	// A new context must enter the same fixture and reach real cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := daemon.Remove(ctx); err != nil || len(m.roster.daemons) != 0 || !daemon.removed {
		t.Fatalf("fresh CephFS cleanup: %v", err)
	}
	if probe.Terminations.Load() != 1 || probe.Execs.Load() != 0 || probe.Stops.Load() != 0 {
		t.Fatal("fresh cleanup did not terminate exactly its owned runtime")
	}
}

func TestSerializedDaemonCleanupNestedGateDeadlinePreservesRetry(t *testing.T) {
	probe := &clustertest.NativeCallCounter{}
	daemon := &Daemon{Container: probe, DaemonName: "a"}
	m := &Container{roster: cephFSDaemonRoster{daemons: []*Daemon{daemon}}}
	daemon.owner = m
	operation := func(ctx context.Context) error { return daemon.Remove(ctx) }
	clustertest.AssertContextLockQueued(t, &daemon.mu, operation)
	if probe.Terminations.Load() != 0 || daemon.removed || len(m.roster.daemons) != 1 {
		t.Fatal("nested deadline lost cleanup ownership")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := operation(ctx); err != nil || probe.Terminations.Load() != 1 {
		t.Fatalf("nested cleanup could not retry with fresh context: %v", err)
	}
}

// blockedStep stops one step of an operation, which calls block from a hook
// of a fake, until the test releases it.
type blockedStep struct{ entered, released chan struct{} }

func newBlockedStep() *blockedStep {
	return &blockedStep{entered: make(chan struct{}), released: make(chan struct{})}
}

func (s *blockedStep) block() { close(s.entered); <-s.released }

// requireOverlapQueued runs operation until it stops in step and requires
// overlap, which another caller makes then, to return the deadline of its own
// context: operation still holds the gate that overlap needs. It calls queued
// before it releases the step, and returns operation's result. It runs in a
// synctest bubble, where an operation that never reaches step is a deadlock.
func requireOverlapQueued(t *testing.T, step *blockedStep, operation func() error, overlap func(context.Context) error, queued func()) error {
	t.Helper()
	release := sync.OnceFunc(func() { close(step.released) })
	defer release()
	done := make(chan error, 1)
	go func() { done <- operation() }()
	<-step.entered
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := overlap(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the overlapping caller did not wait for the operation: %v", err)
	}
	queued()
	release()
	return <-done
}
