// Package faulthook gives fault operations outside package ceph the parts of
// a ceph.Container that are not public API: the cluster's fault registry, its mutex and the private helpers that fault
// operations use. Package ceph registers them in internal/hookreg when it is
// initialized.
//
// The registry is the only way to make a fault known to Terminate. Each kind
// has a phase that package ceph fixes: network delays are undone first and
// block I/O tables second, both with the cluster mutex released, then
// interruptions under it (a failure keeps the network), then pauses, clock
// offsets and finally CPU, I/O and memory limits under it. Callers cannot
// add a phase, change the order or register another cleanup.
//
// Lock rules: Reserve, Settle, Release, Closed, Owns, ClockTarget, OwnedOSD,
// PoolPolicyReady and PoolState need the cluster mutex, held through
// WithTopology or WithTopologyNoContext. A function passed to them must not
// lock a handle's mutex that is itself held while the cluster mutex is
// taken (a network delay lease), must not call a public ceph.Container
// method that takes the cluster mutex, and returns before the hook unlocks.
package faulthook

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/testcontainers/testcontainers-go"
)

// Kind names one family of faults that a cluster tracks.
type Kind string

const (
	// BlockIO restores an owned main-device table before daemon shutdown,
	// without the topology mutex. Its helper has a separate backend lifetime.
	BlockIO Kind = "BlockIO"
	// NetworkProfile holds a netem lease per network and container until its
	// Restore releases it; Terminate restores it first, unlocked.
	NetworkProfile Kind = "NetworkProfile"
	// NetworkInterruption holds a disconnected endpoint per network and
	// container; Terminate restores it under the mutex, and a failure keeps
	// its network.
	NetworkInterruption Kind = "NetworkInterruption"
	// ContainerPause holds a frozen container per ID; Terminate resumes it
	// under the mutex before native commands stop.
	ContainerPause Kind = "ContainerPause"
	// CPULimit holds a CPU bandwidth limit per container ID; Terminate
	// restores it under the mutex after pauses are resumed.
	CPULimit Kind = "CPULimit"
	// IOLimit restores a container/device limit before daemon shutdown.
	IOLimit Kind = "IOLimit"
	// MemoryLimit restores runtime memory controls before daemon shutdown.
	MemoryLimit Kind = "MemoryLimit"
	// ClockOffset holds a wall-clock offset per daemon container ID;
	// Terminate restores it under the mutex after pauses are resumed and
	// before CPU limits are restored and daemons stop.
	ClockOffset Kind = "ClockOffset"
)

// Token identifies one reservation. Only the token that a key still maps to
// settles or releases, so a stale handle cannot release its
// successor.
type Token struct{ entry any }

// Held is what Settle records for a reservation.
type Held struct {
	// Network is the network that an interruption needs back.
	Network string
	// Handle is the public handle that an overlap refusal may return.
	Handle any
	// Undo is what Terminate calls in the kind's phase.
	Undo func(context.Context) error
	// Complete reports a fault that no longer needs Undo. A kind that has it
	// returns the previous handle with an overlap refusal and replaces a
	// complete one; without it the key is held until Release.
	Complete func(context.Context) (bool, error)
}

type hooks interface {
	CheckZoneCrash(context.Context, *ceph.Container, string) (func(ctx context.Context, verify bool) error, error)
	MirrorPeer(*ceph.Container, *ceph.Container, string) bool
	ZoneTargets(context.Context, *ceph.Container, string, bool, bool) (ceph.ZoneLayout, string, []testcontainers.Container, error)
	EnrollZone(context.Context, *ceph.Container, testcontainers.Container) error
	Reserve(ctx context.Context, c *ceph.Container, kind, key string) (any, any, error)
	Settle(c *ceph.Container, token any, network string, handle any, undo func(context.Context) error, complete func(context.Context) (bool, error)) (bool, error)
	Release(c *ceph.Container, token any) bool
	WithTopology(ctx context.Context, c *ceph.Container, fn func() error) error
	WithTopologyNoContext(c *ceph.Container, fn func())
	Closed(c *ceph.Container) bool
	Owns(ctx context.Context, c *ceph.Container, id string) (bool, error)
	ClockTarget(c *ceph.Container, id string) (string, bool, bool)
	ClockFiles() (string, string)
	OwnedLabel(c *ceph.Container) testcontainers.CustomizeRequestOption
	Control(ctx context.Context, c *ceph.Container) (testcontainers.Container, error)
	CLI(ctx context.Context, c *ceph.Container, args ...string) ([]byte, error)
	PoolPolicyReady(c *ceph.Container) error
	PoolState(ctx context.Context, c *ceph.Container, name string) (ceph.PoolState, error)
	CheckPoolID(ctx context.Context, c *ceph.Container, expected ceph.PoolState) error
	OwnedOSD(c *ceph.Container, id int) bool
	BlueStore(c *ceph.Container) bool
	CheckBlockDeviceOSD(c *ceph.Container) error
	OSDIOStore(c *ceph.Container, osd *ceph.OSDContainer) (string, error)
	StartupTimeout(c *ceph.Container) time.Duration
	Terminated() (native, cluster error)
	ClassifyDocker(ctx context.Context, err error) error
	NativeFailure(program string, code int, stdout, stderr []byte) error
	OnlyMissingHostResource(err error) bool
	ZoneRouter(ctx context.Context, c *ceph.Container, zone string, plane ceph.NetworkPlane) (testcontainers.Container, string, error)
	AddBlockDeviceOSD(ctx context.Context, c *ceph.Container, hostPath string, major, minor uint32, sizeBytes int64, lease string) (*ceph.OSDContainer, error)
	JudgeDeviceChain(ctx context.Context, c *ceph.Container, hostPath string, major, minor uint32, sizeBytes int64, lease string,
		evidence func(context.Context) (string, string, uint32, uint32, int64, [3]uint8, int, error)) (string, string)
}

func get() hooks {
	h, ok := hookreg.Fault.(hooks)
	if !ok {
		panic("faulthook: package ceph did not register its fault hooks")
	}
	return h
}

// Reserve reserves key for a fault of kind. The caller holds the mutex and
// has refused a closed cluster with its own error. A refusal of
// NetworkInterruption, ContainerPause, CPULimit, MemoryLimit, IOLimit or
// ClockOffset may return the previous handle, which still needs its undo.
func Reserve(ctx context.Context, c *ceph.Container, kind Kind, key string) (Token, any, error) {
	token, previous, err := get().Reserve(ctx, c, string(kind), key)
	if err != nil {
		return Token{}, previous, err
	}
	return Token{entry: token}, nil, nil
}

// Settle records held for a reservation, or ends the reservation when
// held.Handle is nil. It reports whether Terminate has started meanwhile,
// in which case Terminate did not see the handle and the caller undoes it.
// The caller holds the mutex.
func Settle(c *ceph.Container, token Token, held Held) (bool, error) {
	return get().Settle(c, token.entry, held.Network, held.Handle, held.Undo, held.Complete)
}

// Release forgets the fault of token while its key still maps to it. The
// caller holds the mutex.
func Release(c *ceph.Container, token Token) bool { return get().Release(c, token.entry) }

// WithTopology runs fn with the cluster mutex held, unless ctx ends first.
func WithTopology(ctx context.Context, c *ceph.Container, fn func() error) error {
	return get().WithTopology(ctx, c, fn)
}

// WithTopologyNoContext runs fn with the cluster mutex held, waiting for it
// without a context. It is for finalization only: recording or freeing a
// reservation that must not be dropped when the caller's context ended.
func WithTopologyNoContext(c *ceph.Container, fn func()) { get().WithTopologyNoContext(c, fn) }

// Closed reports a terminated cluster. The caller holds the mutex.
func Closed(c *ceph.Container) bool { return get().Closed(c) }

// Owns reports a container of the cluster's own daemons or its feature
// client. An error, such as ctx ending while the feature client's
// publication is awaited, leaves ownership undetermined: it is not a
// negative result. The caller holds the mutex.
func Owns(ctx context.Context, c *ceph.Container, id string) (bool, error) {
	return get().Owns(ctx, c, id)
}

// ClockTarget resolves a container ID to an owned MON: its daemon name
// (mon.<name>), whether it is armed for clock offsets and whether the cluster
// owns it. The caller holds the mutex.
func ClockTarget(c *ceph.Container, id string) (daemon string, armed, owned bool) {
	return get().ClockTarget(c, id)
}

// ClockFiles returns the container paths of an armed daemon's interposer and
// of its owned timestamp file.
func ClockFiles() (interposer, offset string) { return get().ClockFiles() }

// ZoneRouter returns the router that forwards what leaves zone and the
// bridge of plane, after checking that the bridges of all configured planes contain
// only enrolled zone members and routers. It takes neither the cluster mutex nor a
// handle's mutex; the boundary's own lock is a leaf.
func ZoneRouter(ctx context.Context, c *ceph.Container, zone string, plane ceph.NetworkPlane) (testcontainers.Container, string, error) {
	return get().ZoneRouter(ctx, c, zone, plane)
}

// OwnedLabel labels a helper container as owned by the cluster.
func OwnedLabel(c *ceph.Container) testcontainers.CustomizeRequestOption {
	return get().OwnedLabel(c)
}

// Control returns the container that runs the control CLI.
func Control(ctx context.Context, c *ceph.Container) (testcontainers.Container, error) {
	return get().Control(ctx, c)
}

// CLI runs a Ceph CLI command with the admin identity.
func CLI(ctx context.Context, c *ceph.Container, args ...string) ([]byte, error) {
	return get().CLI(ctx, c, args...)
}

// PoolPolicyReady refuses a terminated cluster or one without a control
// container. The caller holds the mutex.
func PoolPolicyReady(c *ceph.Container) error { return get().PoolPolicyReady(c) }

// PoolState reads one pool. The caller holds the mutex.
func PoolState(ctx context.Context, c *ceph.Container, name string) (ceph.PoolState, error) {
	return get().PoolState(ctx, c, name)
}

// CheckPoolID refuses a pool that was replaced since expected was read.
func CheckPoolID(ctx context.Context, c *ceph.Container, expected ceph.PoolState) error {
	return get().CheckPoolID(ctx, c, expected)
}

// OwnedOSD reports an OSD that the cluster owns and has not purged. The
// caller holds the mutex.
func OwnedOSD(c *ceph.Container, id int) bool { return get().OwnedOSD(c, id) }

// BlueStore reports a cluster with BlueStore OSDs.
func BlueStore(c *ceph.Container) bool { return get().BlueStore(c) }

// OSDIOStore returns the admitted OSD's main BlueStore path under topology lock.
func OSDIOStore(c *ceph.Container, osd *ceph.OSDContainer) (string, error) {
	return get().OSDIOStore(c, osd)
}

// StartupTimeout bounds one fixture operation.
func StartupTimeout(c *ceph.Container) time.Duration { return get().StartupTimeout(c) }

// Terminated returns the error of a fault that Terminate overtook and the
// error of an operation on a terminated cluster.
func Terminated() (native, cluster error) { return get().Terminated() }

// ClassifyDocker classifies a failed Docker call.
func ClassifyDocker(ctx context.Context, err error) error { return get().ClassifyDocker(ctx, err) }

// NativeFailure describes a native command that exited nonzero.
func NativeFailure(program string, code int, stdout, stderr []byte) error {
	return get().NativeFailure(program, code, stdout, stderr)
}

// OnlyMissingHostResource reports an error that only says a container or
// network is already gone.
func OnlyMissingHostResource(err error) bool { return get().OnlyMissingHostResource(err) }

// BlockDevice is the identity a lease owner verified for one device-mapper
// node: its /dev/mapper path on the engine host, its number and its size.
type BlockDevice struct {
	HostPath     string
	Major, Minor uint32
	SizeBytes    int64
}

// CheckBlockDeviceOSD checks the default placement and storage before reservation.
func CheckBlockDeviceOSD(c *ceph.Container) error { return get().CheckBlockDeviceOSD(c) }

// AddBlockDeviceOSD adds one OSD whose BlueStore main device is device, in the
// cluster's default placement, and waits for it to be up and in. The cluster
// must use the default OSD storage. The caller owns the file, loop and
// device-mapper chain behind device and keeps it until JudgeDeviceChain
// reports ChainClear; an error here never releases it. It is internal: no
// public option adds a device-backed OSD.
func AddBlockDeviceOSD(ctx context.Context, c *ceph.Container, device BlockDevice, lease string) (*ceph.OSDContainer, error) {
	return get().AddBlockDeviceOSD(ctx, c, device.HostPath, device.Major, device.Minor, device.SizeBytes, lease)
}

// Fact is a tri-state observation of the lease owner. The zero value is
// unknown and never counts as evidence.
type Fact uint8

const (
	FactUnknown Fact = iota
	FactNo
	FactYes
)

// ChainEvidence is what the lease owner observed about its chain: the lease
// and device it saw, whether the OSD daemon ended, whether every observer
// borrow of the device was closed, whether its opener scan was complete, and
// how many openers that scan found.
type ChainEvidence struct {
	Lease                                      string
	Device                                     BlockDevice
	DaemonStopped, BorrowsClosed, ScanComplete Fact
	Openers                                    int
}

// Outcomes of JudgeDeviceChain. Package ceph names them in
// osdChainOutcomeNames; the two that are not listed here, retain-unknown and
// retain-identity, retain the chain as well.
const (
	// ChainClear is the one outcome that raises no objection.
	ChainClear = "clear"
	// ChainRetainClaim: the cluster still holds a claim on the device.
	ChainRetainClaim = "retain-claim"
	// ChainRetainBusy: the daemon, an observer borrow or an opener still
	// uses the device.
	ChainRetainBusy = "retain-busy"
)

// JudgeDeviceChain joins the cluster's claim table with the owner's evidence
// for device and lease. It is not authority to release anything; it only
// reports that neither receipt objects. It works after Terminate.
func JudgeDeviceChain(ctx context.Context, c *ceph.Container, device BlockDevice, lease string, evidence func(context.Context) (ChainEvidence, error)) (outcome, detail string) {
	var raw func(context.Context) (string, string, uint32, uint32, int64, [3]uint8, int, error)
	if evidence != nil {
		raw = func(ctx context.Context) (string, string, uint32, uint32, int64, [3]uint8, int, error) {
			ev, err := evidence(ctx)
			return ev.Lease, ev.Device.HostPath, ev.Device.Major, ev.Device.Minor, ev.Device.SizeBytes,
				[3]uint8{uint8(ev.DaemonStopped), uint8(ev.BorrowsClosed), uint8(ev.ScanComplete)}, ev.Openers, err
		}
	}
	return get().JudgeDeviceChain(ctx, c, device.HostPath, device.Major, device.Minor, device.SizeBytes, lease, raw)
}

// MirrorPeer checks the owner and configured peer of a mirror daemon.
func MirrorPeer(home, peer *ceph.Container, id string) bool { return get().MirrorPeer(home, peer, id) }

// ZoneTargets returns the layout, helper image and resident daemons under the topology lock.
func ZoneTargets(ctx context.Context, c *ceph.Container, zone string, site, mirrorTargets bool) (ceph.ZoneLayout, string, []testcontainers.Container, error) {
	return get().ZoneTargets(ctx, c, zone, site, mirrorTargets)
}

// EnrollZone enrolls a restarted daemon.
func EnrollZone(ctx context.Context, c *ceph.Container, ctr testcontainers.Container) error {
	return get().EnrollZone(ctx, c, ctr)
}

// CheckZoneCrash checks instance faults and returns a MON endpoint pin under the topology lock.
func CheckZoneCrash(ctx context.Context, c *ceph.Container, id string) (func(ctx context.Context, verify bool) error, error) {
	return get().CheckZoneCrash(ctx, c, id)
}
