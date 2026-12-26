package fault

import (
	"context"
	"errors"
	"io"
	"maps"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// memoryTestContainer replaces only helper removal and the canceler's exec; no
// Docker work runs here. A gone container answers both as Docker does.
type memoryTestContainer struct {
	testcontainers.Container
	removed int
	gone    bool
	id      string
	err     error
}

func (c *memoryTestContainer) GetContainerID() string {
	if c.id != "" {
		return c.id
	}
	return "memory-target"
}
func (c *memoryTestContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	c.removed++
	if c.gone {
		return errdefs.ErrNotFound
	}
	return c.err
}

// Exec answers the canceler: the process is still there (exit 3) until the
// container is gone.
func (c *memoryTestContainer) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.gone {
		return 0, nil, errdefs.ErrNotFound
	}
	return 3, nil, nil
}

// memoryTestEngine scripts native observations rather than emulating cgroups.
// The real Python compare/write rules are exercised in internal/memorylimit.
type memoryTestEngine struct {
	helper    memoryTestContainer
	state     container.State
	requests  []memorylimit.Request
	run       func(memorylimit.Request) (memorylimit.Snapshot, error)
	cancelErr error
	cancels   int
	inspected []string
}

func newMemoryTestEngine() *memoryTestEngine {
	return &memoryTestEngine{state: container.State{Running: true, Pid: 12, StartedAt: "start"}}
}
func memoryTestSnapshot() memorylimit.Snapshot {
	return memorylimit.Snapshot{Identity: cgrouplimit.Identity{PID: 12, Start: "ticks", Path: "/docker/memory-target", Inode: 19}, Swap: "0", Events: map[string]uint64{"high": 0, "max": 0, "oom": 0, "oom_kill": 0}, Limits: map[string]string{"memory.high": "max", "memory.max": "134217728"}}
}
func (e *memoryTestEngine) backend() memoryLimitEngine {
	return memoryLimitEngine{
		inspect: func(_ context.Context, id string) (mobycl.ContainerInspectResult, error) {
			e.inspected = append(e.inspected, id)
			state := e.state
			return mobycl.ContainerInspectResult{Container: container.InspectResponse{State: &state, Config: &container.Config{Image: "fixture"}}}, nil
		},
		start: func(context.Context, string) (testcontainers.Container, error) { return &e.helper, nil },
		run: func(_ context.Context, _ testcontainers.Container, r memorylimit.Request) (memorylimit.Snapshot, error) {
			e.requests = append(e.requests, r)
			if e.run != nil {
				return e.run(r)
			}
			return memoryTestSnapshot(), nil
		},
		cancel: func(context.Context, testcontainers.Container, string, string) error { e.cancels++; return e.cancelErr },
	}
}

func TestMemoryLimitRestoresOnlySelectedFiniteAndUnlimitedKeys(t *testing.T) {
	e := newMemoryTestEngine()
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{HighBytes: 16777216, MaxBytes: 33554432}, e.backend())
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	last := e.requests[len(e.requests)-1]
	if !last.Restore || !maps.Equal(last.Change, map[string]string{"memory.high": "max", "memory.max": "134217728"}) {
		t.Fatalf("restoration altered unrelated settings: %+v", last)
	}
	if err := lease.Restore(t.Context()); err != nil || e.helper.removed != 1 {
		t.Fatalf("non-idempotent cleanup: %v %d", err, e.helper.removed)
	}
}

func TestMemoryLimitRetainsLostApplyAndRestoreReplies(t *testing.T) {
	e := newMemoryTestEngine()
	lost := errors.New("lost reply")
	stage := 0
	e.run = func(r memorylimit.Request) (memorylimit.Snapshot, error) {
		if len(r.Change) > 0 {
			stage++
			if stage <= 2 {
				return memorylimit.Snapshot{}, lost
			}
		}
		return memoryTestSnapshot(), nil
	}
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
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

func TestMemoryLimitFencesRestartAndForeignState(t *testing.T) {
	for _, kind := range []string{"restart", "foreign"} {
		t.Run(kind, func(t *testing.T) {
			e := newMemoryTestEngine()
			lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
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
				e.run = func(memorylimit.Request) (memorylimit.Snapshot, error) {
					return memorylimit.Snapshot{}, errors.New("memory.high/max changed outside the lease")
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

func TestMemoryLimitSettlesPendingCommandBeforeRestoration(t *testing.T) {
	e := newMemoryTestEngine()
	e.run = func(r memorylimit.Request) (memorylimit.Snapshot, error) {
		if len(r.Change) > 0 && !r.Restore {
			return memorylimit.Snapshot{}, &supervised.NotStoppedError{Marker: "owned", Err: context.Canceled}
		}
		return memoryTestSnapshot(), nil
	}
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
	if lease == nil || !errors.Is(err, context.Canceled) {
		t.Fatal("missing partial lease", err)
	}
	e.cancelErr = errors.New("still running")
	calls := len(e.requests)
	if _, err := lease.Status(t.Context()); err == nil || len(e.requests) != calls || lease.cgroup.pending.Marker != "owned" {
		t.Fatal("status raced or lost pending apply", err)
	}
	if err := lease.Restore(t.Context()); err == nil || len(e.requests) != calls {
		t.Fatal("restore raced pending apply", err)
	}
	e.cancelErr = nil
	if err := lease.Restore(t.Context()); err != nil || e.cancels != 2 {
		t.Fatal("retry", err)
	}
}

// A Terminate that cannot confirm the pending write still removes the helper and
// the target by the owner label; the removal is set by hand here. The canceler
// is the real one, so the test covers the error that a missing helper gives it.
func TestMemoryLimitFinishesAfterItsHelperWasRemovedWithAPendingCommand(t *testing.T) {
	for _, retry := range []string{"Restore", "Terminate"} {
		t.Run(retry, func(t *testing.T) {
			c, e := cpuCluster(), newMemoryTestEngine()
			e.run = func(r memorylimit.Request) (memorylimit.Snapshot, error) {
				if len(r.Change) > 0 {
					return memorylimit.Snapshot{}, &supervised.NotStoppedError{Marker: "owned", Err: context.Canceled}
				}
				return memoryTestSnapshot(), nil
			}
			backend := e.backend()
			backend.cancel = supervised.Cancel
			inspect := backend.inspect
			backend.inspect = func(ctx context.Context, target string) (mobycl.ContainerInspectResult, error) {
				if e.helper.gone {
					return mobycl.ContainerInspectResult{}, errdefs.ErrNotFound
				}
				return inspect(ctx, target)
			}
			lease, err := applyMemoryLimitInCluster(t.Context(), c, pauseTestContainer{id: "control"}, MemoryLimit{MaxBytes: 33554432}, backend)
			if lease == nil || !errors.Is(err, context.Canceled) {
				t.Fatal("missing partial lease", err)
			}
			if err := c.Terminate(t.Context()); err == nil || lease.cgroup.complete || lease.cgroup.pending == nil {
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

func TestMemoryLimitRetainsHelperRemovalFailure(t *testing.T) {
	e := newMemoryTestEngine()
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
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

func TestMemoryLimitKeepsNativeOOMOutcomeAfterDaemonExit(t *testing.T) {
	e := newMemoryTestEngine()
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
	if err != nil {
		t.Fatal(err)
	}
	e.state.Running = false
	e.state.Pid = 0
	e.state.OOMKilled = true
	e.state.ExitCode = 137
	calls := len(e.requests)
	status, err := lease.Status(t.Context())
	if err != nil || status.Kernel != nil || status.LastKernel == nil || !status.OOMKilled || status.Running || status.ExitCode != 137 {
		t.Fatalf("lost native outcome: %+v %v", status, err)
	}
	status.LastKernel.Events["oom_kill"] = 999
	again, err := lease.Status(t.Context())
	if err != nil || again.LastKernel.Events["oom_kill"] == 999 {
		t.Fatal("caller mutated retained reading")
	}
	if err := lease.Restore(t.Context()); err != nil || len(e.requests) != calls || e.helper.removed != 1 {
		t.Fatalf("stopped target was written or cleanup lost: %v", err)
	}
}

func TestMemoryLimitAdmissionAndQueuedCancellationSendNothing(t *testing.T) {
	for _, state := range []container.State{{Running: false, StartedAt: "start"}, {Running: true, Paused: true, StartedAt: "start"}, {Running: true, Restarting: true, StartedAt: "start"}} {
		e := newMemoryTestEngine()
		e.state = state
		lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
		if err == nil || lease != nil || len(e.requests) != 0 {
			t.Fatalf("unprovable target admitted: %+v %v", state, err)
		}
	}
	e := newMemoryTestEngine()
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	lease.cgroup.mu.Lock()
	if err := lease.Restore(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancellation: %v", err)
	}
	lease.cgroup.mu.Unlock()
	if lease.cgroup.complete || e.helper.removed != 0 {
		t.Fatal("cancellation discarded cleanup")
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryAlignmentBeforeHelper(t *testing.T) {
	for _, limit := range []MemoryLimit{{HighBytes: 1000000}, {MaxBytes: 4097}} {
		lease, err := applyMemoryLimitInCluster(t.Context(), cpuCluster(), pauseTestContainer{id: "control"}, limit, memoryLimitEngine{})
		if lease != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("unaligned limit: %v %v", lease, err)
		}
	}
}

func TestMemoryLimitCreateFailureAllowsRetry(t *testing.T) {
	c, e := cpuCluster(), newMemoryTestEngine()
	b := e.backend()
	failed := errors.New("creation refused")
	b.start = func(context.Context, string) (testcontainers.Container, error) { return nil, failed }
	target := pauseTestContainer{id: "control"}
	limit := MemoryLimit{MaxBytes: 33554432}
	if lease, err := applyMemoryLimitInCluster(t.Context(), c, target, limit, b); lease != nil || !errors.Is(err, failed) {
		t.Fatalf("lease %v, err %v", lease, err)
	}
	lease, err := applyMemoryLimitInCluster(t.Context(), c, target, limit, e.backend())
	if err != nil || lease == nil {
		t.Fatalf("retry: %v", err)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryLimitClusterTeardownRetainsFailedRestoration(t *testing.T) {
	c := cpuCluster()
	e := newMemoryTestEngine()
	lease, err := applyMemoryLimitInCluster(t.Context(), c, pauseTestContainer{id: "control"}, MemoryLimit{MaxBytes: 33554432}, e.backend())
	if err != nil || lease == nil {
		t.Fatal(err)
	}
	previous, err := applyMemoryLimitInCluster(t.Context(), c, pauseTestContainer{id: "control"}, MemoryLimit{MaxBytes: 16777216}, e.backend())
	if !errors.Is(err, ceph.ErrInvalidRequest) || previous != lease || !errors.Is(err, ErrPreviousFault) {
		t.Fatal("overlap did not retain the original lease", err)
	}
	e.helper.err = errors.New("remove failed")
	if err := c.Terminate(t.Context()); err == nil || lease.cgroup.complete {
		t.Fatal("failed cleanup discarded lease", err)
	}
	e.helper.err = nil
	if err := c.Terminate(t.Context()); err != nil || !lease.cgroup.complete {
		t.Fatal("teardown retry", err)
	}
}
func TestMemoryLimitRejectsUnownedTargetBeforeHelper(t *testing.T) {
	e := newMemoryTestEngine()
	lease, err := applyMemoryLimitInCluster(t.Context(), cpuCluster(), pauseTestContainer{id: "foreign"}, MemoryLimit{MaxBytes: 33554432}, e.backend())
	if lease != nil || !errors.Is(err, ceph.ErrInvalidRequest) || len(e.requests) != 0 {
		t.Fatal("unowned target admitted", err)
	}
}

func TestMemoryLimitFencesTheOriginalContainerID(t *testing.T) {
	e := newMemoryTestEngine()
	e.helper.id = "original"
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, e.backend())
	if err != nil {
		t.Fatal(err)
	}
	e.helper.id = "replacement"
	if _, err := lease.Status(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, id := range e.inspected {
		if id != "original" {
			t.Fatalf("mutable container redirected the lease to %q", id)
		}
	}
	for _, request := range e.requests {
		if request.Container != "original" {
			t.Fatalf("controller request redirected to %q", request.Container)
		}
	}
}

func TestMemoryLimitPartialStartupOwnsOnlyTheHelper(t *testing.T) {
	e := newMemoryTestEngine()
	failed := errors.New("helper did not confirm startup")
	backend := e.backend()
	backend.start = func(context.Context, string) (testcontainers.Container, error) { return &e.helper, failed }
	lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{MaxBytes: 33554432}, backend)
	if lease == nil || !errors.Is(err, failed) || lease.cgroup.sent {
		t.Fatalf("partial startup lost the helper: %v %v", lease, err)
	}
	if err := lease.Restore(t.Context()); err != nil || len(e.requests) != 0 || e.helper.removed != 1 || !lease.cgroup.complete {
		t.Fatalf("partial startup cleanup: %v, %d requests", err, len(e.requests))
	}
}
