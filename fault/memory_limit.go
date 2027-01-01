package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// MemoryLimit selects positive byte limits for memory.high (reclaim and
// throttling) and memory.max (a hard ceiling that can invoke cgroup OOM).
// Zero leaves that control unchanged; at least one must be positive. Each
// selected limit must be below its current baseline and a multiple of the
// engine kernel's page size (usually 4096).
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
// non-nil lease returned with an error must be restored: the limit may be
// set, a helper command may still run, or the helper could not be removed. A
// limit refused before its change was sent returns no lease. The cluster also
// retains a returned lease for teardown.
type MemoryLimitLease struct {
	cgroup   cgroupHelper
	engine   memoryLimitEngine
	id       string
	last     *MemoryLimitReading
	request  memorylimit.Request
	baseline memorylimit.Snapshot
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
// An overlap with an incomplete fault returns its earlier handle and an
// error matching ErrPreviousFault. Only the original owner should undo it.
//
//purpose:condition
func ApplyMemoryLimit(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, limit MemoryLimit) (*MemoryLimitLease, error) {
	return applyMemoryLimitInCluster(ctx, c, ctr, limit, nativeMemoryLimitEngine(c))
}

func applyMemoryLimitInCluster(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, limit MemoryLimit, engine memoryLimitEngine) (lease *MemoryLimitLease, err error) {
	if err := requireCluster(c, "a memory limit"); err != nil {
		return nil, err
	}
	if len(limit.values()) == 0 {
		return nil, nshelper.InvalidRequest("a memory limit needs at least one positive limit")
	}
	// Every kernel page size is a multiple of 4096. The helper reports the real one.
	if limit.HighBytes%4096 != 0 || limit.MaxBytes%4096 != 0 {
		return nil, nshelper.InvalidRequest("memory limits must be multiples of 4096 bytes")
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
			return overlapError(previous, err)
		}
		lease, err = applyMemoryLimit(ctx, ctr, limit, engine)
		held := faulthook.Held{}
		if lease != nil {
			held = faulthook.Held{Handle: lease, Undo: lease.Restore, Complete: lease.cgroup.isComplete}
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

func nativeMemoryLimitEngine(c *ceph.Container) memoryLimitEngine {
	return memoryLimitEngine{inspect: inspectMemoryTarget, run: memorylimit.Run, cancel: supervised.Cancel, start: func(ctx context.Context, image string) (testcontainers.Container, error) {
		return memorylimit.Start(ctx, image, faulthook.OwnedLabel(c))
	}}
}

func inspectMemoryTarget(ctx context.Context, id string) (mobycl.ContainerInspectResult, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return mobycl.ContainerInspectResult{}, err
	}
	defer func() { _ = docker.Close() }()
	return docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
}

func applyMemoryLimit(ctx context.Context, target testcontainers.Container, limit MemoryLimit, engine memoryLimitEngine) (*MemoryLimitLease, error) {
	// The lease fences the ID admitted here, never the handle's current one.
	id := target.GetContainerID()
	lease := &MemoryLimitLease{engine: engine, id: id, cgroup: cgroupHelper{name: "memory", limit: "a memory limit", cancel: engine.cancel, start: engine.start,
		inspect: func(ctx context.Context) (mobycl.ContainerInspectResult, error) {
			info, err := engine.inspect(ctx, id)
			return info, faulthook.ClassifyDocker(ctx, err)
		}}}
	before, err := lease.cgroup.admit(ctx)
	if err != nil {
		return nil, err
	}
	lease.request = memorylimit.Request{PID: lease.cgroup.generation.PID, Container: id}
	if err := lease.apply(ctx, before.Container.Config.Image, limit); err != nil {
		gone, err := lease.cgroup.abandon(ctx, err)
		if gone {
			return nil, err
		}
		return lease, err
	}
	return lease, nil
}

// apply starts the helper, admits limit against the baseline and the kernel's
// page size, and sends it.
func (lease *MemoryLimitLease) apply(ctx context.Context, image string, limit MemoryLimit) error {
	err := lease.cgroup.begin(ctx, image)
	if err != nil {
		return err
	}
	lease.baseline, err = lease.run(ctx, lease.request)
	if err != nil {
		return err
	}
	lease.request.Identity = &lease.baseline.Identity
	lease.request.Swap = lease.baseline.Swap
	lease.last = memoryReading(lease.baseline)
	lease.request.Baseline = lease.baseline.Limits
	lease.request.Applied = limit.values()
	for key, value := range lease.request.Applied {
		next, _ := strconv.ParseUint(value, 10, 64)
		if page := lease.baseline.PageSize; next%page != 0 {
			return nshelper.InvalidRequest("memory limit %s must be a multiple of the engine kernel's page size of %d bytes", key, page)
		}
		baseline := lease.baseline.Limits[key]
		if baseline == "max" {
			continue
		}
		old, parseErr := strconv.ParseUint(baseline, 10, 64)
		if parseErr != nil || next >= old {
			return nshelper.InvalidRequest("memory limit %s must be below its finite baseline", key)
		}
	}
	return lease.cgroup.send(ctx, func(ctx context.Context) error {
		change := lease.request
		change.Change = maps.Clone(change.Applied)
		_, err := lease.run(ctx, change)
		return err
	})
}

func (lease *MemoryLimitLease) run(ctx context.Context, request memorylimit.Request) (memorylimit.Snapshot, error) {
	result, err := lease.engine.run(ctx, lease.cgroup.helper, request)
	if err == nil {
		lease.last = memoryReading(result)
	}
	lease.cgroup.track(err)
	return result, err
}

// Restore puts selected memory controls back to their exact finite or
// unlimited baseline and removes the helper. Foreign selected values, swap
// changes and a restarted generation are refused without overwriting them.
// A stopped or removed target has no live runtime limit to restore. Cleanup
// retains partial/uncertain writes and is retryable and idempotent, including
// after cancellation or a lost reply. A command that is not known to have
// ended is cancelled first; when that is not possible, Restore removes the
// helper to end it and restores the controls through a new one. A nil lease
// has nothing to restore.
//
//purpose:condition,lifetime
func (lease *MemoryLimitLease) Restore(ctx context.Context) error {
	if lease == nil {
		return nil
	}
	return lease.cgroup.release(ctx, func(ctx context.Context) error {
		request := lease.request
		request.Restore = true
		request.Change = make(map[string]string)
		for key := range request.Applied {
			request.Change[key] = request.Baseline[key]
		}
		_, err := lease.run(ctx, request)
		return err
	})
}

// Status reads native memory counters from the admitted running generation,
// or Docker's retained outcome after it stops. It refuses restarted targets,
// and a lease with a command that is not known to have ended until Restore,
// with ceph.ErrInvalidRequest.
// LastKernel is historical and never substitutes for an unavailable live
// reading. After Restore only the retained reading and Docker outcome remain.
//
//purpose:observation
func (lease *MemoryLimitLease) Status(ctx context.Context) (MemoryLimitStatus, error) {
	if lease == nil {
		return MemoryLimitStatus{}, unavailable("memory limit")
	}
	if err := lockMutex(ctx, &lease.cgroup.mu); err != nil {
		return MemoryLimitStatus{}, err
	}
	defer lease.cgroup.mu.Unlock()
	result, err := lease.cgroup.inspect(ctx)
	if err != nil {
		return MemoryLimitStatus{}, err
	}
	if err := lease.cgroup.sameRun(result); err != nil {
		return MemoryLimitStatus{}, err
	}
	state := result.Container.State
	status := MemoryLimitStatus{Running: state.Running, OOMKilled: state.OOMKilled, ExitCode: state.ExitCode, LastKernel: cloneMemoryReading(lease.last)}
	if !state.Running || lease.cgroup.complete {
		return status, nil
	}
	if err := lease.cgroup.settled(); err != nil {
		return status, err
	}
	if err := lease.cgroup.check(ctx); err != nil {
		return status, err
	}
	snapshot, err := lease.run(ctx, lease.request)
	if err != nil {
		return status, err
	}
	if err := lease.cgroup.check(ctx); err != nil {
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
