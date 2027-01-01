package fault

import (
	"context"
	"errors"
	"io"
	"maps"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// ioTestContainer replaces only helper removal and the canceler's exec; no
// Docker work runs here. A gone container answers both as Docker does.
type ioTestContainer struct {
	testcontainers.Container
	removed int
	gone    bool
	err     error
}

func (c *ioTestContainer) GetContainerID() string { return "io-target" }

func (c *ioTestContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	c.removed++
	if c.gone {
		return errdefs.ErrNotFound
	}
	return c.err
}

// Exec answers the canceler: the process is still there (exit 3) until the
// container is gone.
func (c *ioTestContainer) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.gone {
		return 0, nil, errdefs.ErrNotFound
	}
	return 3, nil, nil
}

// ioTestEngine scripts native observations rather than emulating cgroups.
// The real Python compare/write rules are exercised in internal/iolimit.
type ioTestEngine struct {
	helper   ioTestContainer
	state    container.State
	requests []iolimit.Request
	run      func(iolimit.Request) (iolimit.Snapshot, error)
	cancels  int
}

func newIOTestEngine() *ioTestEngine {
	return &ioTestEngine{state: container.State{Running: true, Pid: 12, StartedAt: "start"}}
}

func ioTestSnapshot() iolimit.Snapshot {
	return iolimit.Snapshot{Identity: cgrouplimit.Identity{PID: 12, Start: "ticks", Path: "/docker/io-target", Inode: 19}, Device: "8:0", Limits: map[string]string{"rbps": "max", "wbps": "8192", "riops": "max", "wiops": "100"}}
}

func (e *ioTestEngine) backend() ioLimitEngine {
	return ioLimitEngine{
		inspect: func(context.Context, testcontainers.Container) (mobycl.ContainerInspectResult, error) {
			state := e.state
			return mobycl.ContainerInspectResult{Container: container.InspectResponse{State: &state, Config: &container.Config{Image: "fixture"}}}, nil
		},
		device: func(context.Context, testcontainers.Container, string) (iolimit.Request, error) {
			return iolimit.Request{Device: "8:0"}, nil
		},
		start: func(context.Context, string) (testcontainers.Container, error) { return &e.helper, nil },
		run: func(_ context.Context, _ testcontainers.Container, r iolimit.Request) (iolimit.Snapshot, error) {
			e.requests = append(e.requests, r)
			if e.run != nil {
				return e.run(r)
			}
			return ioTestSnapshot(), nil
		},
		cancel: func(context.Context, testcontainers.Container, string, string) error { e.cancels++; return nil },
	}
}

func TestIOLimitRestoresOnlySelectedFiniteAndUnlimitedKeys(t *testing.T) {
	e := newIOTestEngine()
	lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{ReadBytesPerSecond: 1024, WriteBytesPerSecond: 4096}, e.backend())
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	last := e.requests[len(e.requests)-1]
	if !last.Restore || !maps.Equal(last.Change, map[string]string{"rbps": "max", "wbps": "8192"}) {
		t.Fatalf("restoration altered unrelated settings: %+v", last)
	}
	if err := lease.Restore(t.Context()); err != nil || e.helper.removed != 1 {
		t.Fatalf("non-idempotent cleanup: %v %d", err, e.helper.removed)
	}
}

func TestIOLimitRetainsLostApplyAndRestoreReplies(t *testing.T) {
	e := newIOTestEngine()
	lost := errors.New("lost reply")
	stage := 0
	e.run = func(r iolimit.Request) (iolimit.Snapshot, error) {
		if len(r.Change) > 0 {
			stage++
			if stage <= 2 {
				return iolimit.Snapshot{}, lost
			}
		}
		return ioTestSnapshot(), nil
	}
	lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{WriteBytesPerSecond: 4096}, e.backend())
	if lease == nil || !errors.Is(err, lost) || !lease.cgroup.sent {
		t.Fatalf("lost apply lost ownership: %v %v", lease, err)
	}
	if err := lease.Restore(t.Context()); !errors.Is(err, lost) || lease.cgroup.complete || e.helper.removed != 0 {
		t.Fatalf("lost restore discarded ownership: %v", err)
	}
	if err := lease.Restore(t.Context()); err != nil || !lease.cgroup.complete {
		t.Fatalf("retry: %v", err)
	}
}

func TestIOLimitFencesRestartAndForeignState(t *testing.T) {
	for _, kind := range []string{"restart", "foreign"} {
		t.Run(kind, func(t *testing.T) {
			e := newIOTestEngine()
			lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{WriteIOPS: 10}, e.backend())
			if err != nil {
				t.Fatal(err)
			}
			calls := len(e.requests)
			if kind == "restart" {
				e.state.StartedAt = "another-start"
				if _, err := lease.Status(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
					t.Fatalf("status after restart: %v", err)
				}
			} else {
				e.run = func(iolimit.Request) (iolimit.Snapshot, error) {
					return iolimit.Snapshot{}, errors.New("io.max changed outside the lease")
				}
			}
			if err := lease.Restore(t.Context()); err == nil || lease.cgroup.complete || e.helper.removed != 0 {
				t.Fatalf("unsafe completion: %v", err)
			}
			if kind == "restart" && len(e.requests) != calls {
				t.Fatal("wrote to restarted target")
			}
		})
	}
}

func TestIOLimitSettlesPendingCommandBeforeRestoration(t *testing.T) {
	e := newIOTestEngine()
	e.run = func(r iolimit.Request) (iolimit.Snapshot, error) {
		if len(r.Change) > 0 && !r.Restore {
			return iolimit.Snapshot{}, &supervised.NotStoppedError{Marker: "owned", Err: context.Canceled}
		}
		return ioTestSnapshot(), nil
	}
	lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{ReadIOPS: 10}, e.backend())
	if lease == nil || !errors.Is(err, context.Canceled) {
		t.Fatal("missing partial lease", err)
	}
	calls := len(e.requests)
	if _, err := lease.Status(t.Context()); err == nil || len(e.requests) != calls || lease.cgroup.pending != "owned" {
		t.Fatal("status raced or lost pending apply", err)
	}
	if err := lease.Restore(t.Context()); err != nil || e.cancels != 1 || e.helper.removed != 1 {
		t.Fatal("restore after the cancellation", err)
	}
}

// applyIOLimitInCluster applies and registers a limit as ApplyIOLimit does, but
// with the scripted engine and without a real OSD.
func applyIOLimitInCluster(t *testing.T, c *ceph.Container, limit IOLimit, engine ioLimitEngine) (lease *IOLimitLease, err error) {
	t.Helper()
	err = faulthook.WithTopology(t.Context(), c, func() (err error) {
		lease, err = registerIOLimit(t.Context(), c, pauseTestContainer{id: "osd"}, "store", limit, engine)
		return err
	})
	return lease, err
}

// A Terminate that cannot confirm the pending write still removes the helper and
// the target by the owner label; the removal is set by hand here. The canceler
// is the real one, so the test covers the error that a missing helper gives it.
func TestIOLimitFinishesAfterItsHelperWasRemovedWithAPendingCommand(t *testing.T) {
	for _, retry := range []string{"Restore", "Terminate"} {
		t.Run(retry, func(t *testing.T) {
			c, e := cpuCluster(), newIOTestEngine()
			e.run = func(r iolimit.Request) (iolimit.Snapshot, error) {
				if len(r.Change) > 0 {
					return iolimit.Snapshot{}, &supervised.NotStoppedError{Marker: "owned", Err: context.Canceled}
				}
				return ioTestSnapshot(), nil
			}
			backend := e.backend()
			backend.cancel = supervised.Cancel
			inspect := backend.inspect
			backend.inspect = func(ctx context.Context, target testcontainers.Container) (mobycl.ContainerInspectResult, error) {
				if e.helper.gone {
					return mobycl.ContainerInspectResult{}, errdefs.ErrNotFound
				}
				return inspect(ctx, target)
			}
			lease, err := applyIOLimitInCluster(t, c, IOLimit{ReadIOPS: 10}, backend)
			if lease == nil || !errors.Is(err, context.Canceled) {
				t.Fatal("missing partial lease", err)
			}
			e.helper.err = errors.New("removal unavailable")
			if err := c.Terminate(t.Context()); err == nil || lease.cgroup.complete || lease.cgroup.pending == "" {
				t.Fatal("an unconfirmed cancellation settled the command", err)
			}
			e.helper.gone = true
			undo := lease.Restore
			if retry == "Terminate" {
				undo = func(ctx context.Context) error { return c.Terminate(ctx) }
			}
			if err := undo(t.Context()); err != nil || !lease.cgroup.complete {
				t.Fatal("cleanup after the helper was removed", err)
			}
		})
	}
}

func TestIOLimitRetainsHelperRemovalFailure(t *testing.T) {
	e := newIOTestEngine()
	lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{ReadIOPS: 10}, e.backend())
	if err != nil {
		t.Fatal(err)
	}
	e.helper.err = errors.New("removal unavailable")
	if err := lease.Restore(t.Context()); err == nil || lease.cgroup.complete || lease.cgroup.sent {
		t.Fatal("cleanup ownership", err)
	}
	calls := len(e.requests)
	e.helper.err = nil
	if err := lease.Restore(t.Context()); err != nil || len(e.requests) != calls {
		t.Fatal("replayed restoration during cleanup retry", err)
	}
}

func TestIOLimitFailedCreationHasNoLease(t *testing.T) {
	e := newIOTestEngine()
	b := e.backend()
	failed := errors.New("creation refused")
	b.start = func(context.Context, string) (testcontainers.Container, error) { return nil, failed }
	lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{WriteIOPS: 10}, b)
	if lease != nil || !errors.Is(err, failed) {
		t.Fatalf("lease %v, err %v", lease, err)
	}
}

func TestIOStatusReadsOnlyItsCounters(t *testing.T) {
	type counters struct{ rbytes, wbytes, rios, wios uint64 }
	for _, tc := range []struct {
		name, stat string
		want       counters
		ok         bool
	}{
		{"unused fields", "8:0 rbytes=1 wbytes=2 rios=3 wios=4 dbytes=0 dios=0 depth=max flag", counters{1, 2, 3, 4}, true},
		{"another device", "7:0 rbytes=bad\n8:0 rbytes=1 wbytes=2 rios=3 wios=4", counters{1, 2, 3, 4}, true},
		{"no device line", "7:0 rbytes=1 wbytes=2 rios=3 wios=4", counters{}, true},
		{"no counters yet", "8:0 use_delay=0", counters{}, true},
		{"malformed counter", "8:0 rbytes=max wbytes=2 rios=3 wios=4", counters{}, false},
		{"counter without a value", "8:0 rbytes wbytes=2 rios=3 wios=4", counters{}, false},
		{"missing counter", "8:0 rbytes=1 wbytes=2 rios=3 depth=max", counters{}, false},
		{"repeated counter", "8:0 rbytes=1 wbytes=2 rios=3 rios=4", counters{}, false},
		{"repeated beside all counters", "8:0 rbytes=1 wbytes=2 rios=3 wios=4 rios=5", counters{}, false},
		{"only a controller's field", "8:0  depth=max", counters{}, true},
		{"no line end after an idle device", "8:0 7:0 rbytes=1 wbytes=2 rios=3 wios=4", counters{}, true},
		{"behind an idle device", "7:0 8:0 rbytes=1 wbytes=2 rios=3 wios=4", counters{1, 2, 3, 4}, true},
	} {
		snapshot := ioTestSnapshot()
		snapshot.Stat = tc.stat
		status, err := ioStatus(snapshot)
		if (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got := (counters{status.ReadBytes, status.WriteBytes, status.ReadOperations, status.WriteOperations}); err == nil && got != tc.want {
			t.Errorf("%s: read %+v, want %+v", tc.name, got, tc.want)
		}
	}
}
