package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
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
// non-nil lease returned with an error must be restored: the limit may be
// set, a helper command may still run, or the helper could not be removed. A
// limit refused before its change was sent returns no lease. The cluster also
// retains a returned lease for teardown.
type IOLimitLease struct {
	cgroup   cgroupHelper
	engine   ioLimitEngine
	target   testcontainers.Container
	request  iolimit.Request
	baseline iolimit.Snapshot
}

// ApplyIOLimit limits an owned running BlueStore OSD without restarting it.
// It resolves the store's engine-side backing device, including a named
// volume or overlay upper directory, and maps a partition to its parent
// disk as the kernel I/O controller requires. Memory-backed stores and
// unresolved devices are refused. A MemStore OSD returns ceph.ErrInvalidRequest.
// The engine must provide cgroup v2 io.max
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
// An overlap with an incomplete fault returns its earlier handle and an
// error matching ErrPreviousFault. Only the original owner should undo it.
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
		lease, err = registerIOLimit(ctx, c, osd.Container, path, limit, nativeIOLimitEngine(c))
		return err
	})
	return lease, err
}

// registerIOLimit applies a limit to an admitted target and registers its
// lease. The caller holds the cluster mutex.
func registerIOLimit(ctx context.Context, c *ceph.Container, target testcontainers.Container, path string, limit IOLimit, engine ioLimitEngine) (*IOLimitLease, error) {
	token, previous, err := faulthook.Reserve(ctx, c, faulthook.IOLimit, target.GetContainerID())
	if err != nil {
		lease, _ := previous.(*IOLimitLease)
		return lease, overlapError(previous, err)
	}
	lease, err := applyIOLimit(ctx, target, path, limit, engine)
	held := faulthook.Held{}
	if lease != nil {
		held = faulthook.Held{Handle: lease, Undo: lease.Restore, Complete: lease.cgroup.isComplete}
	}
	_, settleErr := faulthook.Settle(c, token, held)
	return lease, errors.Join(err, settleErr)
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

func nativeIOLimitEngine(c *ceph.Container) ioLimitEngine {
	return ioLimitEngine{inspect: inspectIOTarget, device: iolimit.Device, run: iolimit.Run, cancel: supervised.Cancel, start: func(ctx context.Context, image string) (testcontainers.Container, error) {
		return iolimit.Start(ctx, image, faulthook.OwnedLabel(c))
	}}
}

func inspectIOTarget(ctx context.Context, target testcontainers.Container) (mobycl.ContainerInspectResult, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return mobycl.ContainerInspectResult{}, err
	}
	defer func() { _ = docker.Close() }()
	return docker.ContainerInspect(ctx, target.GetContainerID(), mobycl.ContainerInspectOptions{})
}

func applyIOLimit(ctx context.Context, target testcontainers.Container, path string, limit IOLimit, engine ioLimitEngine) (*IOLimitLease, error) {
	lease := &IOLimitLease{engine: engine, target: target, cgroup: cgroupHelper{name: "I/O", limit: "an I/O limit", cancel: engine.cancel, start: engine.start,
		inspect: func(ctx context.Context) (mobycl.ContainerInspectResult, error) {
			info, err := engine.inspect(ctx, target)
			return info, faulthook.ClassifyDocker(ctx, err)
		}}}
	before, err := lease.cgroup.admit(ctx)
	if err != nil {
		return nil, err
	}
	lease.request, err = engine.device(ctx, target, path)
	if err != nil {
		return nil, err
	}
	lease.request.PID, lease.request.Container = lease.cgroup.generation.PID, target.GetContainerID()
	if err := lease.apply(ctx, before.Container.Config.Image, limit); err != nil {
		gone, err := lease.cgroup.abandon(ctx, err)
		if gone {
			return nil, err
		}
		return lease, err
	}
	return lease, nil
}

// apply starts the helper, admits limit against the baseline and sends it.
func (lease *IOLimitLease) apply(ctx context.Context, image string, limit IOLimit) error {
	err := lease.cgroup.begin(ctx, image)
	if err != nil {
		return err
	}
	lease.baseline, err = lease.run(ctx, lease.request)
	if err != nil {
		return err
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
			return nshelper.InvalidRequest("I/O limit %s must be below its finite baseline", key)
		}
	}
	return lease.cgroup.send(ctx, func(ctx context.Context) error {
		change := lease.request
		change.Change = maps.Clone(change.Applied)
		_, err := lease.run(ctx, change)
		return err
	})
}

func (lease *IOLimitLease) run(ctx context.Context, request iolimit.Request) (iolimit.Snapshot, error) {
	result, err := lease.engine.run(ctx, lease.cgroup.helper, request)
	lease.cgroup.track(err)
	return result, err
}

// Restore returns the selected io.max keys to their exact baseline and
// removes the helper. Other devices and keys remain untouched. A partial
// apply or lost reply remains owned; retry settles the current kernel state.
// A command that is not known to have ended is cancelled first; when that is
// not possible, Restore removes the helper to end it and restores the keys
// through a new one.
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

// Status reads io.max, the device's io.stat and cgroup io.pressure from the
// admitted running generation. A restart, and a command that is not known to
// have ended until Restore, returns ceph.ErrInvalidRequest.
// Status is available while the lease owns its
// helper; after successful Restore the helper is gone and Status refuses.
// Counters are cumulative, and I/O pressure alone does not attribute a stall
// to this limit. Compare a bounded workload with a restored control.
//
//purpose:observation
func (lease *IOLimitLease) Status(ctx context.Context) (IOLimitStatus, error) {
	if lease == nil {
		return IOLimitStatus{}, unavailable("I/O limit")
	}
	if err := lockMutex(ctx, &lease.cgroup.mu); err != nil {
		return IOLimitStatus{}, err
	}
	defer lease.cgroup.mu.Unlock()
	if lease.cgroup.complete || lease.request.Identity == nil {
		return IOLimitStatus{}, nshelper.InvalidRequest("the I/O lease has no active observation helper")
	}
	if err := lease.cgroup.settled(); err != nil {
		return IOLimitStatus{}, err
	}
	if err := lease.cgroup.check(ctx); err != nil {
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
	err := ioCounters(snapshot.Stat, snapshot.Device, map[string]*uint64{"rbytes": &status.ReadBytes, "wbytes": &status.WriteBytes, "rios": &status.ReadOperations, "wios": &status.WriteOperations})
	return status, err
}

// ioCounters reads the counters that wanted names of one device from io.stat.
// The kernel prints a device's number and, in one write, all four counters,
// which it leaves out together while all are zero. Other fields depend on the
// kernel and its I/O controllers. Kernels such as 5.15 end no line for a device
// without any field, so the number of the next device can follow on the same
// line.
func ioCounters(stat, device string, wanted map[string]*uint64) error {
	current := ""
	found := make(map[string]bool, len(wanted))
	for _, field := range strings.Fields(stat) {
		key, raw, pair := strings.Cut(field, "=")
		if !pair && deviceNumber.MatchString(field) {
			current = field
			continue
		}
		dest := wanted[key]
		if dest == nil || current != device {
			continue
		}
		if found[key] {
			return fmt.Errorf("io.stat repeats %s of the device", key)
		}
		value, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid io.stat field %q: %w", field, err)
		}
		*dest, found[key] = value, true
	}
	if len(found) != 0 && len(found) != len(wanted) {
		return fmt.Errorf("io.stat reports %d of the %d I/O counters of the device", len(found), len(wanted))
	}
	return nil
}

// deviceNumber matches the MAJOR:MINOR number that starts a device in io.stat.
var deviceNumber = regexp.MustCompile(`^[0-9]+:[0-9]+$`)
