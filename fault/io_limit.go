package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// IOLimit selects positive limits for an OSD's backing device. Zero leaves
// that key unchanged; at least one key must be positive. Limits constrain
// all I/O attributed to the container and device, including other paths on
// that device. They allow bursts and do not impose a fixed latency.
type IOLimit struct {
	ReadBytesPerSecond, WriteBytesPerSecond uint64
	ReadIOPS, WriteIOPS                     uint64
}

func (limit IOLimit) values() map[string]string {
	result := make(map[string]string)
	for k, v := range map[string]uint64{"rbps": limit.ReadBytesPerSecond, "wbps": limit.WriteBytesPerSecond, "riops": limit.ReadIOPS, "wiops": limit.WriteIOPS} {
		if v != 0 {
			result[k] = strconv.FormatUint(v, 10)
		}
	}
	return result
}

// IOLimitStatus is the kernel's io.max and cumulative io.stat account of
// the selected device. A zero limit means unlimited. Pressure is the raw
// cgroup io.pressure reading; it measures all I/O stalls, not just this fault.
type IOLimitStatus struct {
	Device                                                 string
	Limits                                                 IOLimit
	ReadBytes, WriteBytes, ReadOperations, WriteOperations uint64
	Pressure                                               string
}

// IOLimitLease owns selected io.max keys and its privileged helper. A
// non-nil lease returned with an error must be restored, even if only
// helper startup succeeded. The cluster also retains it for teardown.
type IOLimitLease struct {
	engine         ioLimitEngine
	mu             sync.Mutex
	target         testcontainers.Container
	helper         testcontainers.Container
	generation     cpuGeneration
	request        iolimit.Request
	baseline       iolimit.Snapshot
	sent, complete bool
	pending        *supervised.NotStoppedError
}

// ApplyIOLimit limits an owned running BlueStore OSD without restarting it.
// It resolves the store's engine-side backing device, including a named
// volume or overlay upper directory, and maps a partition to its parent
// disk as the kernel I/O controller requires. Memory-backed stores and
// unresolved devices are refused. The engine must provide cgroup v2 io.max
// and allow a root privileged helper with host PID and cgroup namespaces.
// The helper uses the OSD's image, which must provide Python 3 and sleep;
// it has no network or Docker socket and never changes ancestor cgroups.
//
// Each selected key's current finite or unlimited value is retained. One
// lease per OSD is allowed. Restore before stopping, restarting, detaching
// or replacing the OSD. A successful application proves effective settings,
// not workload attribution or a particular SUT response; Status exposes
// the native counters a test can compare around its workload.
//
//purpose:condition
func ApplyIOLimit(ctx context.Context, c *ceph.Container, osd *ceph.OSDContainer, limit IOLimit) (lease *IOLimitLease, err error) {
	if err := requireCluster(c, "an I/O limit"); err != nil {
		return nil, err
	}
	if len(limit.values()) == 0 {
		return nil, nshelper.InvalidRequest("an I/O limit needs at least one positive limit")
	}
	err = faulthook.WithTopology(ctx, c, func() error {
		if faulthook.Closed(c) {
			_, err := faulthook.Terminated()
			return err
		}
		path, err := faulthook.OSDIOStore(c, osd)
		if err != nil {
			return err
		}
		token, previous, err := faulthook.Reserve(ctx, c, faulthook.IOLimit, osd.GetContainerID())
		if err != nil {
			lease, _ = previous.(*IOLimitLease)
			return err
		}
		lease, err = applyIOLimit(ctx, osd.Container, path, limit, nativeIOLimitEngine())
		held := faulthook.Held{}
		if lease != nil {
			held = faulthook.Held{Handle: lease, Undo: lease.Restore, Complete: lease.isComplete}
		}
		_, settleErr := faulthook.Settle(c, token, held)
		return errors.Join(err, settleErr)
	})
	return lease, err
}

// ioLimitEngine substitutes only Docker and native commands in lifecycle tests.
//
//testdouble:dependency-port
type ioLimitEngine struct {
	inspect func(context.Context, testcontainers.Container) (mobycl.ContainerInspectResult, error)
	device  func(context.Context, testcontainers.Container, string) (iolimit.Request, error)
	start   func(context.Context, string) (testcontainers.Container, error)
	run     func(context.Context, testcontainers.Container, iolimit.Request) (iolimit.Snapshot, error)
	cancel  func(context.Context, testcontainers.Container, string, string) error
}

func nativeIOLimitEngine() ioLimitEngine {
	return ioLimitEngine{inspect: inspectIOTarget, device: iolimit.Device, run: iolimit.Run, cancel: supervised.Cancel, start: iolimit.Start}
}

func inspectIOTarget(ctx context.Context, target testcontainers.Container) (mobycl.ContainerInspectResult, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return mobycl.ContainerInspectResult{}, err
	}
	defer func() { _ = docker.Close() }()
	return docker.ContainerInspect(ctx, target.GetContainerID(), mobycl.ContainerInspectOptions{})
}

func ioGeneration(result mobycl.ContainerInspectResult) (cpuGeneration, error) {
	c := result.Container
	if c.State == nil || c.Config == nil || c.State.StartedAt == "" {
		return cpuGeneration{}, errors.New("incomplete I/O target inspection")
	}
	if !c.State.Running || c.State.Paused || c.State.Restarting {
		return cpuGeneration{}, nshelper.InvalidRequest("an I/O limit needs the same running, unpaused target")
	}
	return cpuGeneration{StartedAt: c.State.StartedAt, PID: c.State.Pid, RestartCount: c.RestartCount}, nil
}

func applyIOLimit(ctx context.Context, target testcontainers.Container, path string, limit IOLimit, engine ioLimitEngine) (*IOLimitLease, error) {
	before, err := engine.inspect(ctx, target)
	if err != nil {
		return nil, err
	}
	generation, err := ioGeneration(before)
	if err != nil {
		return nil, err
	}
	request, err := engine.device(ctx, target, path)
	if err != nil {
		return nil, err
	}
	request.PID, request.Container = generation.PID, target.GetContainerID()
	lease := &IOLimitLease{engine: engine, target: target, generation: generation, request: request}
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
	lease.request.Resolved = lease.baseline.Device
	lease.request.Baseline = lease.baseline.Limits
	lease.request.Applied = limit.values()
	for key, value := range lease.request.Applied {
		baseline := lease.baseline.Limits[key]
		if baseline == "max" {
			continue
		}
		old, parseErr := strconv.ParseUint(baseline, 10, 64)
		next, _ := strconv.ParseUint(value, 10, 64)
		if parseErr != nil || next >= old {
			return lease, nshelper.InvalidRequest("I/O limit %s must be below its finite baseline", key)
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

func (lease *IOLimitLease) check(ctx context.Context) error {
	result, err := lease.engine.inspect(ctx, lease.target)
	if err != nil {
		return err
	}
	generation, err := ioGeneration(result)
	if err != nil {
		return err
	}
	if generation != lease.generation {
		return errors.New("the I/O limited target was restarted or replaced")
	}
	return nil
}

func (lease *IOLimitLease) run(ctx context.Context, request iolimit.Request) (iolimit.Snapshot, error) {
	result, err := lease.engine.run(ctx, lease.helper, request)
	var pending *supervised.NotStoppedError
	if errors.As(err, &pending) {
		lease.pending = pending
	}
	return result, err
}

func (lease *IOLimitLease) isComplete(ctx context.Context) (bool, error) {
	if err := lockMutex(ctx, &lease.mu); err != nil {
		return false, err
	}
	defer lease.mu.Unlock()
	return lease.complete, nil
}

// Restore returns the selected io.max keys to their exact baseline and
// removes the helper. Other devices and keys remain untouched. A partial
// apply or lost reply remains owned; retry settles the current kernel state.
// Foreign values and a restarted target are refused without overwriting
// them. A removed target or stopped generation has no live cgroup limit to
// restore. Restore never restarts a daemon. It is retryable and idempotent,
// including helper removal; a nil lease is already restored.
//
//purpose:condition,lifetime
func (lease *IOLimitLease) Restore(ctx context.Context) error {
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
		if err := lease.engine.cancel(ctx, lease.helper, "I/O controller", lease.pending.Marker); err != nil {
			return err
		}
		lease.pending = nil
	}
	if lease.sent {
		result, err := lease.engine.inspect(ctx, lease.target)
		if err != nil && !errdefs.IsNotFound(err) {
			return err
		}
		if err == nil {
			state := result.Container.State
			if state == nil {
				return errors.New("I/O target inspection has no state")
			}
			if state.StartedAt != lease.generation.StartedAt || result.Container.RestartCount != lease.generation.RestartCount {
				return errors.New("the I/O limited target was restarted")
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

// Status reads io.max, the device's io.stat and cgroup io.pressure from the
// admitted running generation. It is available while the lease owns its
// helper; after successful Restore the helper is gone and Status refuses.
// Counters are cumulative, and I/O pressure alone does not attribute a stall
// to this limit. Compare a bounded workload with a restored control.
//
//purpose:observation
func (lease *IOLimitLease) Status(ctx context.Context) (IOLimitStatus, error) {
	if lease == nil {
		return IOLimitStatus{}, unavailable("I/O limit")
	}
	if err := lockMutex(ctx, &lease.mu); err != nil {
		return IOLimitStatus{}, err
	}
	defer lease.mu.Unlock()
	if lease.complete || lease.request.Identity == nil {
		return IOLimitStatus{}, nshelper.InvalidRequest("the I/O lease has no active observation helper")
	}
	if lease.pending != nil {
		return IOLimitStatus{}, errors.New("restore the unsettled I/O operation before reading status")
	}
	if err := lease.check(ctx); err != nil {
		return IOLimitStatus{}, err
	}
	snapshot, err := lease.run(ctx, lease.request)
	if err != nil {
		return IOLimitStatus{}, err
	}
	return ioStatus(snapshot)
}

func ioStatus(snapshot iolimit.Snapshot) (IOLimitStatus, error) {
	status := IOLimitStatus{Device: snapshot.Device, Pressure: snapshot.Pressure}
	for key, dest := range map[string]*uint64{"rbps": &status.Limits.ReadBytesPerSecond, "wbps": &status.Limits.WriteBytesPerSecond, "riops": &status.Limits.ReadIOPS, "wiops": &status.Limits.WriteIOPS} {
		if snapshot.Limits[key] == "max" {
			continue
		}
		value, err := strconv.ParseUint(snapshot.Limits[key], 10, 64)
		if err != nil {
			return status, err
		}
		*dest = value
	}
	for _, line := range strings.Split(snapshot.Stat, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != snapshot.Device {
			continue
		}
		for _, field := range fields[1:] {
			key, raw, ok := strings.Cut(field, "=")
			if !ok {
				return status, fmt.Errorf("invalid io.stat field %q", field)
			}
			value, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return status, err
			}
			switch key {
			case "rbytes":
				status.ReadBytes = value
			case "wbytes":
				status.WriteBytes = value
			case "rios":
				status.ReadOperations = value
			case "wios":
				status.WriteOperations = value
			}
		}
	}
	return status, nil
}
