package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// MemoryLimit selects positive byte limits for memory.high (reclaim and
// throttling) and memory.max (a hard ceiling that can invoke cgroup OOM).
// Zero leaves that control unchanged; at least one must be positive. Each
// selected limit must be page-aligned and below its current baseline.
// Limits apply to all processes in the container, with no fixed failure time.
type MemoryLimit struct {
	HighBytes, MaxBytes uint64
}

func (limit MemoryLimit) values() map[string]string {
	result := make(map[string]string)
	for k, v := range map[string]uint64{"memory.high": limit.HighBytes, "memory.max": limit.MaxBytes} {
		if v != 0 {
			result[k] = strconv.FormatUint(v, 10)
		}
	}
	return result
}

// MemoryLimitReading is one live cgroup v2 memory observation. A limit of
// "max" is unlimited; SwapMax is the independent swap-only limit, unchanged
// by the lease. Events are cumulative memory.events.local counters. Compare
// readings around a bounded workload to attribute reclaim or cgroup OOM.
type MemoryLimitReading struct {
	High, Max, SwapMax string
	CurrentBytes       uint64
	Events             map[string]uint64
	Pressure           string
}

// MemoryLimitStatus joins Docker's outcome for the admitted generation to
// its live kernel reading. Kernel is nil after that generation stops;
// OOMKilled and ExitCode retain Docker's outcome without an in-target exec.
// ExitCode alone never proves OOM. LastKernel is the lease's last successful
// live reading and is explicitly historical, including after Restore.
type MemoryLimitStatus struct {
	Running, OOMKilled bool
	ExitCode           int
	Kernel, LastKernel *MemoryLimitReading
}

// MemoryLimitLease owns selected memory controls and its privileged helper. A
// non-nil lease returned with an error must be restored, even if only
// helper startup succeeded. The cluster also retains it for teardown.
type MemoryLimitLease struct {
	engine         memoryLimitEngine
	mu             sync.Mutex
	id             string
	last           *MemoryLimitReading
	helper         testcontainers.Container
	generation     cpuGeneration
	request        memorylimit.Request
	baseline       memorylimit.Snapshot
	sent, complete bool
	pending        *supervised.NotStoppedError
}

// ApplyMemoryLimit lowers memory.high and/or memory.max on a running owned
// cluster container without replacing it. A privileged root helper with
// host PID and cgroup namespaces reads and writes the
// admitted cgroup v2 generation from outside the constrained container. It
// uses the target image (Python 3 and sleep required), no network or Docker
// socket, and changes no ancestor, swap, protection or Docker configuration.
// A stopped container loses this runtime-only limit; Restore does not restart
// it or reverse lost data. Restore before restarting or replacing the target.
//
// memory.high causes reclaim/throttling, not an OOM request. memory.max may
// kill a process before application can be verified; a non-nil lease returned
// with any error remains owned and must be restored. Status retains Docker's
// OOM outcome when no live cgroup reading is possible. Only one memory lease
// per container is allowed. Cluster Terminate also restores the lease.
//
//purpose:condition
func ApplyMemoryLimit(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, limit MemoryLimit) (*MemoryLimitLease, error) {
	return applyMemoryLimitInCluster(ctx, c, ctr, limit, nativeMemoryLimitEngine())
}

func applyMemoryLimitInCluster(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, limit MemoryLimit, engine memoryLimitEngine) (lease *MemoryLimitLease, err error) {
	if err := requireCluster(c, "a memory limit"); err != nil {
		return nil, err
	}
	if len(limit.values()) == 0 {
		return nil, nshelper.InvalidRequest("a memory limit needs at least one positive limit")
	}
	err = faulthook.WithTopology(ctx, c, func() error {
		if faulthook.Closed(c) {
			_, err := faulthook.Terminated()
			return err
		}
		if ctr == nil || ctr.GetContainerID() == "" {
			return nshelper.InvalidRequest("a memory limit needs a started owned container")
		}
		owned, err := faulthook.Owns(ctx, c, ctr.GetContainerID())
		if err != nil {
			return fmt.Errorf("resolve the memory limit target's ownership: %w", err)
		}
		if !owned {
			return nshelper.InvalidRequest("a memory limit requires a daemon or client owned by this cluster")
		}
		token, previous, err := faulthook.Reserve(ctx, c, faulthook.MemoryLimit, ctr.GetContainerID())
		if err != nil {
			lease, _ = previous.(*MemoryLimitLease)
			return err
		}
		lease, err = applyMemoryLimit(ctx, ctr, limit, engine)
		held := faulthook.Held{}
		if lease != nil {
			held = faulthook.Held{Handle: lease, Undo: lease.Restore, Complete: lease.isComplete}
		}
		_, settleErr := faulthook.Settle(c, token, held)
		return errors.Join(err, settleErr)
	})
	return lease, err
}

// memoryLimitEngine substitutes only Docker and native commands in lifecycle tests.
//
//testdouble:dependency-port
type memoryLimitEngine struct {
	inspect func(context.Context, string) (mobycl.ContainerInspectResult, error)
	start   func(context.Context, string) (testcontainers.Container, error)
	run     func(context.Context, testcontainers.Container, memorylimit.Request) (memorylimit.Snapshot, error)
	cancel  func(context.Context, testcontainers.Container, string, string) error
}

func nativeMemoryLimitEngine() memoryLimitEngine {
	return memoryLimitEngine{inspect: inspectMemoryTarget, run: memorylimit.Run, cancel: supervised.Cancel, start: memorylimit.Start}
}

func inspectMemoryTarget(ctx context.Context, id string) (mobycl.ContainerInspectResult, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return mobycl.ContainerInspectResult{}, err
	}
	defer func() { _ = docker.Close() }()
	return docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
}

func memoryGeneration(result mobycl.ContainerInspectResult) (cpuGeneration, error) {
	c := result.Container
	if c.State == nil || c.Config == nil || c.State.StartedAt == "" {
		return cpuGeneration{}, errors.New("incomplete memory target inspection")
	}
	if !c.State.Running || c.State.Paused || c.State.Restarting {
		return cpuGeneration{}, nshelper.InvalidRequest("a memory limit needs the same running, unpaused target")
	}
	return cpuGeneration{StartedAt: c.State.StartedAt, PID: c.State.Pid, RestartCount: c.RestartCount}, nil
}

func applyMemoryLimit(ctx context.Context, target testcontainers.Container, limit MemoryLimit, engine memoryLimitEngine) (*MemoryLimitLease, error) {
	id := target.GetContainerID()
	before, err := engine.inspect(ctx, id)
	if err != nil {
		return nil, err
	}
	generation, err := memoryGeneration(before)
	if err != nil {
		return nil, err
	}
	request := memorylimit.Request{PID: generation.PID, Container: id}
	lease := &MemoryLimitLease{engine: engine, id: id, generation: generation, request: request}
	lease.helper, err = engine.start(ctx, before.Container.Config.Image)
	if err != nil {
		if lease.helper == nil {
			return nil, err
		}
		return lease, err
	}
	lease.baseline, err = lease.run(ctx, lease.request)
	if err != nil {
		return lease, err
	}
	lease.request.Identity = &lease.baseline.Identity
	lease.request.Swap = lease.baseline.Swap
	lease.last = memoryReading(lease.baseline)
	lease.request.Baseline = lease.baseline.Limits
	lease.request.Applied = limit.values()
	for key, value := range lease.request.Applied {
		next, _ := strconv.ParseUint(value, 10, 64)
		if next%4096 != 0 {
			return lease, nshelper.InvalidRequest("memory limits must be multiples of 4096 bytes")
		}
		baseline := lease.baseline.Limits[key]
		if baseline == "max" {
			continue
		}
		old, parseErr := strconv.ParseUint(baseline, 10, 64)
		if parseErr != nil || next >= old {
			return lease, nshelper.InvalidRequest("memory limit %s must be below its finite baseline", key)
		}
	}
	if err := lease.check(ctx); err != nil {
		return lease, err
	}
	change := lease.request
	change.Change = maps.Clone(change.Applied)
	lease.sent = true
	_, err = lease.run(ctx, change)
	return lease, err
}

func (lease *MemoryLimitLease) check(ctx context.Context) error {
	result, err := lease.engine.inspect(ctx, lease.id)
	if err != nil {
		return err
	}
	generation, err := memoryGeneration(result)
	if err != nil {
		return err
	}
	if generation != lease.generation {
		return errors.New("the memory limited target was restarted or replaced")
	}
	return nil
}

func (lease *MemoryLimitLease) run(ctx context.Context, request memorylimit.Request) (memorylimit.Snapshot, error) {
	result, err := lease.engine.run(ctx, lease.helper, request)
	if err == nil {
		lease.last = memoryReading(result)
	}
	var pending *supervised.NotStoppedError
	if errors.As(err, &pending) {
		lease.pending = pending
	}
	return result, err
}

func (lease *MemoryLimitLease) isComplete(ctx context.Context) (bool, error) {
	if err := lockMutex(ctx, &lease.mu); err != nil {
		return false, err
	}
	defer lease.mu.Unlock()
	return lease.complete, nil
}

// Restore puts selected memory controls back to their exact finite or
// unlimited baseline and removes the helper. Foreign selected values, swap
// changes and a restarted generation are refused without overwriting them.
// A stopped or removed target has no live runtime limit to restore. Cleanup
// retains partial/uncertain writes and is retryable and idempotent, including
// after cancellation or a lost reply. A nil lease has nothing to restore.
//
//purpose:condition,lifetime
func (lease *MemoryLimitLease) Restore(ctx context.Context) error {
	if lease == nil {
		return nil
	}
	if err := lockMutex(ctx, &lease.mu); err != nil {
		return err
	}
	defer lease.mu.Unlock()
	if lease.complete {
		return nil
	}
	if lease.pending != nil {
		if err := lease.engine.cancel(ctx, lease.helper, "memory controller", lease.pending.Marker); err != nil {
			return err
		}
		lease.pending = nil
	}
	if lease.sent {
		result, err := lease.engine.inspect(ctx, lease.id)
		if err != nil && !errdefs.IsNotFound(err) {
			return err
		}
		if err == nil {
			state := result.Container.State
			if state == nil {
				return errors.New("memory target inspection has no state")
			}
			if state.Restarting || state.StartedAt != lease.generation.StartedAt || result.Container.RestartCount != lease.generation.RestartCount {
				return errors.New("the memory limited target was restarted")
			}
			if state.Running {
				if err := lease.check(ctx); err != nil {
					return err
				}
				request := lease.request
				request.Restore = true
				request.Change = make(map[string]string)
				for key := range request.Applied {
					request.Change[key] = request.Baseline[key]
				}
				if _, err := lease.run(ctx, request); err != nil {
					return err
				}
			}
		}
		lease.sent = false
	}
	if lease.helper != nil {
		if err := lease.helper.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil && !errdefs.IsNotFound(err) {
			return err
		}
	}
	lease.complete = true
	return nil
}

// Status reads native memory counters from the admitted running generation,
// or Docker's retained outcome after it stops. It refuses restarted targets.
// LastKernel is historical and never substitutes for an unavailable live
// reading. After Restore only the retained reading and Docker outcome remain.
//
//purpose:observation
func (lease *MemoryLimitLease) Status(ctx context.Context) (MemoryLimitStatus, error) {
	if lease == nil {
		return MemoryLimitStatus{}, unavailable("memory limit")
	}
	if err := lockMutex(ctx, &lease.mu); err != nil {
		return MemoryLimitStatus{}, err
	}
	defer lease.mu.Unlock()
	result, err := lease.engine.inspect(ctx, lease.id)
	if err != nil {
		return MemoryLimitStatus{}, err
	}
	state := result.Container.State
	if state == nil || state.Restarting || state.StartedAt != lease.generation.StartedAt || result.Container.RestartCount != lease.generation.RestartCount {
		return MemoryLimitStatus{}, errors.New("the memory target generation changed")
	}
	status := MemoryLimitStatus{Running: state.Running, OOMKilled: state.OOMKilled, ExitCode: state.ExitCode, LastKernel: cloneMemoryReading(lease.last)}
	if !state.Running || lease.complete {
		return status, nil
	}
	if lease.pending != nil {
		return status, errors.New("restore the unsettled memory operation before reading status")
	}
	if err := lease.check(ctx); err != nil {
		return status, err
	}
	snapshot, err := lease.run(ctx, lease.request)
	if err != nil {
		return status, err
	}
	if err := lease.check(ctx); err != nil {
		return status, err
	}
	status.Kernel = memoryReading(snapshot)
	status.LastKernel = cloneMemoryReading(status.Kernel)
	return status, nil
}

func memoryReading(s memorylimit.Snapshot) *MemoryLimitReading {
	return &MemoryLimitReading{High: s.Limits["memory.high"], Max: s.Limits["memory.max"], SwapMax: s.Swap, CurrentBytes: s.Current, Events: maps.Clone(s.Events), Pressure: s.Pressure}
}
func cloneMemoryReading(r *MemoryLimitReading) *MemoryLimitReading {
	if r == nil {
		return nil
	}
	c := *r
	c.Events = maps.Clone(r.Events)
	return &c
}
