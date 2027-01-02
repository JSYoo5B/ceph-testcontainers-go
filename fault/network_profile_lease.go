package fault

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// NetworkProfileStatus is what the kernel reports for a profile's interface,
// read through the helper. It is native state, not the requested NetworkProfile.
type NetworkProfileStatus struct {
	// Applied means that the profile's own netem qdisc is the root qdisc of the
	// interface it was applied to (with peers, that its own hierarchy is,
	// with the expected priority map and one filter for each peer), and that
	// nothing the lease did not add is under that root.
	Applied bool
	// Gone means that the shaped interface no longer exists: the target
	// stopped, restarted, was removed or was disconnected from the network,
	// and the profile ended with it.
	Gone bool
	// Interface is the shaped interface's current name.
	Interface string
	// RootKind and RootHandle describe the interface's current root qdisc.
	RootKind, RootHandle string
	// Delay and Jitter are the kernel's values while Applied.
	Delay, Jitter time.Duration
	// Loss is the kernel's loss percentage while Applied.
	Loss float64
	// Rate and QueueLimit are the netem qdisc's configured rate and queue
	// limit while Applied: the kernel's configuration, not a throughput that
	// anything achieved. Rate is zero without a rate limit.
	Rate       NetworkRate
	QueueLimit int
	// Reorder, Duplicate and Corrupt are the netem qdisc's configured packet
	// faults while Applied, and Gap its reorder gap (1 with a Reorder): the
	// kernel's configuration. None of them shows that a packet was affected;
	// the receiver's transport counters can.
	Reorder, Duplicate, Corrupt NetworkPacketFault
	Gap                         int
	// Packets, Bytes and Drops are the netem qdisc's counters while Applied.
	// With peers they count only the selected packets, of all peers. Drops
	// includes the packets that Loss dropped and those that found the queue
	// full.
	Packets, Bytes, Drops uint64
	// Overlimits and Requeues are the netem qdisc's other counters, and
	// Backlog (bytes) and QueueLength (packets) what waits in its queue, all
	// while Applied. With a Reorder, Requeues counts the packets that netem
	// sent ahead. They are counters, not rates: to know a throughput,
	// measure the workload, or compare Bytes over a period you time.
	// A counter that tc did not report reads as zero here. Counters tells it
	// from an observed zero and says whether two reads can be subtracted.
	Overlimits, Requeues, Backlog, QueueLength uint64
	// Qdiscs is tc's JSON output for the interface.
	Qdiscs json.RawMessage
	// Filters is tc's egress filter output for the interface, with the keys
	// of each u32 filter under "matches".
	Filters json.RawMessage

	// state is the judgement of internal/netem that the fields report.
	state netem.State
}

// NetworkProfileLease owns one netem profile on a container's network endpoint,
// applied from a helper container in the target's network namespace that
// alone has NET_ADMIN. Restore removes the profile and the helper. A non-nil
// lease returned with an error must be restored: the change may have been
// applied. Restore is retryable. Its exported fields describe the profile.
// Status and Restore use the endpoint and filter identities captured at apply.
type NetworkProfileLease struct {
	// ContainerID and NetworkName identify the shaped endpoint.
	ContainerID, NetworkName string
	// SandboxID is the Docker network sandbox of the target when the profile
	// was applied, and Namespace the kernel's name of its network namespace.
	SandboxID, Namespace string
	// Interface, InterfaceIndex, MACAddress and Address identify the
	// shaped interface inside that namespace.
	Interface      string
	InterfaceIndex int
	MACAddress     string
	Address        netip.Addr
	// HelperImageID is the image of the helper that applied the profile.
	HelperImageID string
	// Delay and Jitter are the requested values.
	Delay, Jitter time.Duration
	// Peer and PeerPort are the requested Peer and PeerPort.
	Peer     netip.Addr
	PeerPort uint16
	// Peers is the whole selection: Peer and PeerPort as one entry, or the
	// requested Peers. Empty means the whole interface.
	Peers []NetworkPeer
	// Loss is the requested loss percentage.
	Loss float64
	// Rate is the requested rate, and QueueLimit the queue limit that the
	// lease installed with it: the requested one, or
	// DefaultNetworkQueueLimit. Both are zero without a Rate.
	Rate       NetworkRate
	QueueLimit int
	// Reorder, Duplicate and Corrupt are the requested packet faults.
	Reorder, Duplicate, Corrupt NetworkPacketFault
	// Direction and Phase are the requested ones.
	Direction NetworkDirection
	Phase     NetworkPhase
	// SourcePorts says that each of Peers' ports is the TCP source port of
	// what this endpoint sends, not the destination port: it is set on the
	// leases in PeerLeases, whose Peers are the target's addresses.
	SourcePorts bool
	// PeerLeases holds, for Inbound and BothDirections, one lease on each
	// selected peer's endpoint, shaping what that peer sends to the target.
	// Restore restores them with the rest; each has its own Status. With
	// Inbound alone the lease applies nothing to the target's endpoint, and
	// its own Status is refused. The slice describes the leases captured at
	// apply and editing it does not change which leases Restore restores.
	PeerLeases []*NetworkProfileLease

	mu                                           sync.Mutex
	id, network, sandbox, namespace, helperImage string
	interfaceIndex                               int
	inboundLeases                                []*NetworkProfileLease
	// shapes reports that the lease owns a profile on its own endpoint;
	// an Inbound lease only holds its peers' leases.
	shapes  bool
	backend netemBackend
	helper  testcontainers.Container
	// shape is the hierarchy that the lease owns: its root qdisc, the netem
	// qdisc or with peers the prio qdisc whose third band leads to the netem
	// child, and the peer filters. params is the netem qdisc it installs.
	shape    netem.Shape
	params   netem.Params
	pending  string
	complete bool
	// samples numbers the reads of Counters.
	samples uint64
	release func()
}

// addPeerLease publishes one more peer lease. With BothDirections, Terminate
// may already hold the outer lease and restore it meanwhile. Keep the
// restoration list private and publish a distinct copy.
func (l *NetworkProfileLease) addPeerLease(peer *NetworkProfileLease) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inboundLeases = append(l.inboundLeases, peer)
	l.PeerLeases = slices.Clone(l.inboundLeases)
}

// peerLeases returns the owned peer leases published so far.
func (l *NetworkProfileLease) peerLeases() []*NetworkProfileLease {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.inboundLeases)
}

// pickHandles picks the lease's root handle and, with peers, a different
// handle for its netem child.
func (l *NetworkProfileLease) pickHandles() {
	random := func() string { return fmt.Sprintf("%x:", 0x1000+rand.IntN(0xe000)) }
	l.shape.Handle = random()
	if len(l.shape.Peers) == 0 {
		return
	}
	for l.shape.Child = random(); l.shape.Child == l.shape.Handle; {
		l.shape.Child = random()
	}
}

// verifyApplied reads the kernel's qdisc back and requires exactly the
// requested profile.
func (l *NetworkProfileLease) verifyApplied(ctx context.Context) error {
	status, err := l.read(ctx)
	if err != nil {
		return fmt.Errorf("read the netem profile: %w", err)
	}
	return l.params.Verify(status.state)
}

// newNetworkProfileLease records the requested profile and the target it is
// applied to; the interface, handles and kernel state are filled in later.
func newNetworkProfileLease(backend netemBackend, helper testcontainers.Container, id, network string, state nshelper.Target, imageID string, peers []NetworkPeer, profile NetworkProfile) *NetworkProfileLease {
	lease := &NetworkProfileLease{ContainerID: id, NetworkName: network, SandboxID: state.SandboxID,
		MACAddress: state.MAC, Address: state.Address, HelperImageID: imageID, Delay: profile.Delay,
		Jitter: profile.Jitter, Peer: profile.Peer, PeerPort: profile.PeerPort, Peers: slices.Clone(peers), Loss: profile.Loss, Direction: profile.Direction,
		Phase: profile.Phase, backend: backend, helper: helper, shapes: true,
		id: id, network: network, sandbox: state.SandboxID, helperImage: imageID,
		shape: netem.Shape{Peers: netemPeers(peers), Match: netem.Match{Setup: profile.Phase == ConnectionSetup}}, params: profile.params()}
	lease.Rate, lease.QueueLimit = NetworkRate(lease.params.Rate), lease.params.Limit
	lease.Reorder, lease.Duplicate, lease.Corrupt = profile.Reorder, profile.Duplicate, profile.Corrupt
	return lease
}

// discard removes the helper of a lease that changed nothing in the kernel.
func (l *NetworkProfileLease) discard(ctx context.Context, err error) (*NetworkProfileLease, error) {
	return nil, errors.Join(err, removeNetemHelper(ctx, l.backend, l.helper))
}

// locate finds the one interface with the target's address and MAC, requires
// its root qdisc to be the default one and records it. It then rechecks the
// target: a restart between the first inspection and the helper's start would
// have given the helper a namespace without this endpoint.
func (l *NetworkProfileLease) locate(ctx context.Context, state nshelper.Target) error {
	report, err := inspectNetem(ctx, l.backend, l.helper, "inspect", state.Address.String(), state.MAC)
	if err != nil {
		return err
	}
	if len(report.Links) != 1 {
		return fmt.Errorf("found %d interfaces with the target's address and MAC on %s", len(report.Links), l.network)
	}
	root, err := report.Root()
	if err != nil {
		return err
	}
	if root.Handle != "0:" {
		return nshelper.InvalidRequest("the target's interface has a %s root qdisc (handle %s) that the profile would replace", root.Kind, root.Handle)
	}
	l.namespace, l.interfaceIndex = report.Namespace, report.Links[0].Index
	l.Namespace, l.Interface, l.InterfaceIndex = l.namespace, report.Links[0].Name, l.interfaceIndex
	if again, err := l.backend.target(ctx, l.id, l.network); err != nil || again.SandboxID != state.SandboxID {
		return errors.Join(errors.New("the network profile target restarted while it was being checked"), faulthook.ClassifyDocker(ctx, err))
	}
	return nil
}

// runSteps runs the planned commands in order. On failure keep reports
// whether the change may have reached the kernel, so the lease must be
// returned; otherwise nothing changed and the helper can be discarded.
func (l *NetworkProfileLease) runSteps(ctx context.Context, steps []netem.Step) (keep bool, err error) {
	for i, step := range steps {
		result, err := l.backend.run(ctx, l.helper, step.Label, step.Argv...)
		if err != nil {
			// The command may have reached the kernel; only the lease can tell.
			if marker, unconfirmed := supervised.Unconfirmed(err); unconfirmed {
				l.pending = marker
			}
			return true, fmt.Errorf("%s: %w", step.Label, err)
		}
		if result.ExitCode == 0 && !result.TimedOut {
			continue
		}
		cause := netem.CommandError(step.Label, result)
		if i > 0 {
			// The root is the lease's; Restore removes it with the rest.
			return true, cause
		}
		// tc changes nothing when the kernel refuses the request.
		status, statusErr := l.read(ctx)
		if statusErr != nil || status.Applied || status.RootHandle == l.shape.Handle {
			return true, errors.Join(cause, statusErr)
		}
		return false, cause
	}
	return false, nil
}

// Status reads the shaped interface's qdiscs through the helper. After the
// target restarted, stopped, was removed or left the bridge, it reports Gone.
// With peers it reports Applied only when the root, the netem child and
// exactly the lease's filters, with the requested address and port keys,
// are present and nothing else is under the root; Filters holds tc's filter
// dump with each u32 filter's keys under matches. The counters are the
// child's, so they count only selected packets. A nil lease is refused with
// an error matching ceph.ErrInvalidRequest.
//
//purpose:observation
func (l *NetworkProfileLease) Status(ctx context.Context) (NetworkProfileStatus, error) {
	if l == nil {
		return NetworkProfileStatus{}, unavailable("network profile")
	}
	if err := lockMutex(ctx, &l.mu); err != nil {
		return NetworkProfileStatus{}, err
	}
	defer l.mu.Unlock()
	status, err := l.observe(ctx)
	if err != nil {
		return NetworkProfileStatus{}, err
	}
	if err := status.state.Counters.Check(); err != nil {
		return NetworkProfileStatus{}, fmt.Errorf("read the netem counters: %w", err)
	}
	return status, nil
}

// observe settles and reads the shaped interface; the caller holds l.mu.
func (l *NetworkProfileLease) observe(ctx context.Context) (NetworkProfileStatus, error) {
	if l.complete {
		return NetworkProfileStatus{}, nshelper.InvalidRequest("the network profile was restored")
	}
	if !l.shapes {
		return NetworkProfileStatus{}, nshelper.InvalidRequest("an Inbound profile shapes only its peers' endpoints: read the Status of each lease in PeerLeases")
	}
	if err := l.settle(ctx); err != nil {
		return NetworkProfileStatus{}, err
	}
	return l.read(ctx)
}

// settle confirms that no earlier tc command of the lease can still run, and
// gives the lease a running helper in the target's namespace when the target
// still has it.
func (l *NetworkProfileLease) settle(ctx context.Context) error {
	if l.helper != nil {
		running, _, err := l.backend.helper(ctx, l.helper)
		switch {
		case errdefs.IsNotFound(err):
			// A removed helper runs nothing anymore.
			l.helper, l.pending = nil, ""
		case err != nil:
			return fmt.Errorf("inspect the netem helper: %w", faulthook.ClassifyDocker(ctx, err))
		case !running:
			if err := removeNetemHelper(ctx, l.backend, l.helper); err != nil {
				return err
			}
			l.helper, l.pending = nil, ""
		}
	}
	if l.pending != "" {
		if err := l.backend.cancel(ctx, l.helper, "netem profile", l.pending); err != nil {
			return fmt.Errorf("confirm that the earlier tc command stopped: %w", err)
		}
		l.pending = ""
	}
	if l.helper != nil {
		return nil
	}
	state, err := l.backend.target(ctx, l.id, l.network)
	if errdefs.IsNotFound(err) || err == nil && (!state.Running || state.SandboxID != l.sandbox) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect the network profile target: %w", faulthook.ClassifyDocker(ctx, err))
	}
	// The validated image, by ID: its tag may now name another image.
	helper, err := startNetemHelper(ctx, l.backend, l.helperImage, container.NetworkMode("container:"+l.id))
	if err != nil {
		return fmt.Errorf("replace the netem helper: %w", err)
	}
	l.helper = helper
	return nil
}

// read reports the shaped interface's state; the caller holds l.mu and has
// settled the lease. Without a helper the namespace no longer exists.
func (l *NetworkProfileLease) read(ctx context.Context) (NetworkProfileStatus, error) {
	if l.helper == nil {
		return NetworkProfileStatus{Gone: true}, nil
	}
	// The interface is found by its index: its address, MAC and name may
	// change, but a reconnect creates a new interface with a new index.
	report, err := inspectNetem(ctx, l.backend, l.helper, "index", strconv.Itoa(l.interfaceIndex))
	if err != nil {
		return NetworkProfileStatus{}, err
	}
	// Another namespace, or no interface with that index, is not the shaped
	// interface; its qdiscs are not the lease's.
	if report.Namespace != l.namespace || len(report.Links) != 1 {
		return NetworkProfileStatus{Gone: true}, nil
	}
	state, err := l.shape.Inspect(report)
	if err != nil {
		return NetworkProfileStatus{}, err
	}
	return NetworkProfileStatus{Applied: state.Applied, Interface: report.Links[0].Name, RootKind: state.RootKind, RootHandle: state.RootHandle,
		Delay: state.Delay, Jitter: state.Jitter, Loss: state.Loss, Rate: NetworkRate(state.Rate), QueueLimit: state.Limit,
		Reorder: NetworkPacketFault(state.Reorder), Duplicate: NetworkPacketFault(state.Duplicate), Corrupt: NetworkPacketFault(state.Corrupt), Gap: state.Gap,
		Packets: state.Counters.Packets.Value, Bytes: state.Counters.Bytes.Value, Drops: state.Counters.Drops.Value,
		Overlimits: state.Counters.Overlimits.Value, Requeues: state.Counters.Requeues.Value,
		Backlog: state.Counters.Backlog.Value, QueueLength: state.Counters.Qlen.Value,
		Qdiscs: report.Qdiscs, Filters: report.Filters, state: state}, nil
}

// Restore removes the profile's qdisc and then the helper, after restoring
// each owned peer lease. A profile whose interface is gone needs no removal. A
// root qdisc that someone replaced, or a filter or qdisc that someone added
// under the lease's root, is refused, not removed, and the lease stays
// retryable. A nil lease has nothing to restore.
//
//purpose:condition,lifetime
func (l *NetworkProfileLease) Restore(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if err := lockMutex(ctx, &l.mu); err != nil {
		return err
	}
	defer l.mu.Unlock()
	// Every peer lease is restored, even after the outer lease completed: a
	// peer lease published after an earlier Restore is still restored here.
	// Each peer has its own mutex, so holding l.mu keeps the private list
	// stable without nesting the same lock.
	var inbound error
	for _, peer := range l.inboundLeases {
		inbound = errors.Join(inbound, peer.Restore(ctx))
	}
	if inbound != nil {
		return inbound
	}
	if l.complete {
		return nil
	}
	if !l.shapes {
		l.complete = true
		return nil
	}
	if err := l.settle(ctx); err != nil {
		return err
	}
	status, err := l.read(ctx)
	if err != nil {
		return err
	}
	if !status.Gone {
		// The lease's root goes, also when a selective profile is incomplete,
		// only while everything under it is what the apply added: removing
		// the root removes all of it, so foreign state there is refused even
		// when the profile itself is still applied.
		if status.RootHandle == l.shape.Handle {
			if err := l.shape.OwnedPrefix(status.Qdiscs, status.Filters); err != nil {
				return nshelper.InvalidRequest("the shaped interface's root %s carries state that the lease did not add (%v); remove it, then Restore again", l.shape.Handle, err)
			}
			result, err := l.backend.run(ctx, l.helper, "remove the netem profile", "tc", "qdisc", "del", "dev", status.Interface, "root", "handle", l.shape.Handle)
			if err != nil {
				if marker, unconfirmed := supervised.Unconfirmed(err); unconfirmed {
					l.pending = marker
				}
				return fmt.Errorf("remove the netem profile: %w", err)
			}
			if result.ExitCode != 0 || result.TimedOut {
				return netem.CommandError("remove the netem profile", result)
			}
			if status, err = l.read(ctx); err != nil {
				return err
			}
		}
		if !status.Gone && status.RootHandle != "0:" {
			return nshelper.InvalidRequest("the shaped interface's root qdisc is now %s %s, which the lease does not own", status.RootKind, status.RootHandle)
		}
	}
	if err := removeNetemHelper(ctx, l.backend, l.helper); err != nil {
		return err
	}
	l.helper, l.complete = nil, true
	if l.release != nil {
		l.release()
	}
	return nil
}
