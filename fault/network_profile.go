package fault

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/testcontainers/testcontainers-go"
)

// NetemHelperImage is the netem helper that ceph-testcontainers-images
// publishes for contract 1 of its netem extension, for linux/amd64 and
// linux/arm64. ApplyNetworkProfile never selects it by itself: pass it, or
// another image that meets the contract, as NetworkProfile.HelperImage.
const NetemHelperImage = "ghcr.io/jsyoo5b/ceph-testcontainers-netem:v1"

// MaxNetworkDelay bounds NetworkProfile.Delay.
const MaxNetworkDelay = 10 * time.Second

// MaxNetworkPeers bounds NetworkProfile.Peers.
const MaxNetworkPeers = 16

// NetworkRate is a bandwidth in bits per second, for NetworkProfile.Rate.
type NetworkRate uint64

// Units of NetworkRate, in powers of 1000 as tc counts them.
const (
	BitPerSecond     NetworkRate = 1
	KilobitPerSecond             = 1000 * BitPerSecond
	MegabitPerSecond             = 1000 * KilobitPerSecond
	GigabitPerSecond             = 1000 * MegabitPerSecond
)

// MinNetworkRate and MaxNetworkRate bound NetworkProfile.Rate.
const (
	MinNetworkRate = 64 * KilobitPerSecond
	MaxNetworkRate = 10 * GigabitPerSecond
)

// DefaultNetworkQueueLimit is the netem queue of a rate limit whose
// NetworkProfile.QueueLimit is zero, in packets: tc's default.
const DefaultNetworkQueueLimit = 1000

// MaxNetworkQueueLimit bounds NetworkProfile.QueueLimit.
const MaxNetworkQueueLimit = 100000

// String formats the rate in bit/s with the largest decimal prefix that
// divides it.
func (r NetworkRate) String() string { return netem.FormatRate(uint64(r)) }

// NetworkPacketFault is one of netem's packet faults, for NetworkProfile's
// Reorder, Duplicate and Corrupt: the percentage of the selected packets
// that it affects, and how much each packet's decision depends on the
// previous one's.
type NetworkPacketFault struct {
	// Percent is the probability that a packet is affected, from more than 0
	// to 100. Zero, with a zero Correlation, means no fault.
	Percent float64
	// Correlation, from 0 to 100, makes each packet's random decision this
	// percentage dependent on the previous packet's, so affected packets
	// come in runs. It needs a Percent.
	Correlation float64
}

// IsZero reports whether the fault is off.
//
//purpose:observation
func (f NetworkPacketFault) IsZero() bool {
	return f == NetworkPacketFault{}
}

// String formats the fault as tc's arguments do: the percentage, and the
// correlation when it is not zero.
func (f NetworkPacketFault) String() string { return netem.Fault(f).String() }

var (
	// ErrNetemImageUnsupported reports a helper image that does not meet the
	// netem contract: a missing or broken tc, ip, sh, sleep or python3, or a
	// tc without netem, or, for a Rate, a tc that cannot parse netem's rate,
	// or for a Reorder, Duplicate or Corrupt, a tc that cannot parse that
	// fault with a correlation. It belongs to ceph.ErrImageCapability.
	ErrNetemImageUnsupported = netem.ErrImageUnsupported
	// ErrNetemPermissionDenied reports an engine that did not give the helper
	// NET_ADMIN, or refused a qdisc change for lack of it. It belongs to
	// ceph.ErrEnvironmentUnavailable.
	ErrNetemPermissionDenied = netem.ErrPermissionDenied
	// ErrNetemKernelUnsupported reports a kernel without the netem qdisc,
	// for a profile with peers without the prio qdisc or the u32 classifier, or
	// for a Rate a netem qdisc that does not keep the rate, or for a Reorder,
	// Duplicate or Corrupt one that does not keep that fault, its correlation
	// or, for a Reorder, a gap of 1. It belongs to ceph.ErrEnvironmentUnavailable.
	ErrNetemKernelUnsupported = netem.ErrKernelUnsupported
)

// NetworkProfile configures netem shaping for ApplyNetworkProfile or ApplyLinkProfile.
type NetworkProfile struct {
	// HelperImage is the netem helper image: NetemHelperImage, or another image
	// that meets contract 1 of the netem extension. Required.
	HelperImage string
	// Plane selects the bridge whose endpoint of the target is shaped.
	Plane ceph.NetworkPlane
	// Delay is added to every packet that leaves the target through that
	// endpoint: at least 1ms and at most MaxNetworkDelay, in whole
	// microseconds. With a Loss, a Rate, a Duplicate or a Corrupt it may be
	// zero.
	Delay time.Duration
	// Jitter varies each packet's delay uniformly within ±Jitter. It is at
	// most Delay, in whole microseconds.
	Jitter time.Duration
	// Peer, when set, limits the profile to the packets that the target sends
	// to this address through the endpoint; every other packet leaves
	// unshaped. Peer and PeerPort are the one-peer form of Peers: they select
	// what Peers with the one entry {Peer, PeerPort} selects, and are checked
	// by the same rules. It is an IPv4 address, or an IPv6 address for an
	// endpoint that has one, such as a daemon's address from
	// DaemonAddresses on the same plane. Only packets that leave the target
	// are selected, unless Direction also shapes the peer's side.
	Peer netip.Addr
	// PeerPort, with Peer, limits the profile further to TCP packets to this
	// destination port, such as one of the peer's Messenger ports, and on
	// the peer's side of an Inbound profile to its packets from that port. Zero
	// selects every packet to Peer. An IPv6 packet with extension headers
	// before its TCP header is not selected.
	PeerPort uint16
	// Peers, instead of Peer and PeerPort, limits the profile to the packets
	// that the target sends to any of these peers, each with its own
	// optional TCP destination port, such as several OSDs of a daemon.
	// Every packet that one of them selects gets the same shaping; every
	// other packet leaves unshaped. It holds at most
	// MaxNetworkPeers distinct entries, of either family.
	Peers []NetworkPeer
	// Direction selects which side of the paths to the selected peers is
	// shaped: Outbound (the zero value) what the target sends, Inbound what
	// the peers send to the target, BothDirections both. Inbound and
	// BothDirections need a Peer or Peers; see NetworkDirection.
	Direction NetworkDirection
	// Phase selects which packets of a selected path are shaped: AllPackets
	// (the zero value), or ConnectionSetup, only TCP segments with SYN set.
	// ConnectionSetup needs a Peer or Peers; see NetworkPhase.
	Phase NetworkPhase
	// Loss drops this percentage of the packets that the profile applies to,
	// at random and independently, from more than 0 to 100. With 100 every
	// selected packet is dropped: with a Peer or Peers, the target's packets
	// to those peers, and only those, never arrive. Zero drops nothing.
	Loss float64
	// Rate, when set, limits the selected packets to this bandwidth, from
	// MinNetworkRate to MaxNetworkRate in whole bytes per second (a multiple
	// of 8 bit/s), with netem's rate in the same qdisc as the Delay and Loss.
	// netem sends each packet only after the previous one has taken its
	// length over the rate, so there is no burst: a packet counts with its
	// Ethernet header, as the kernel queues it, and a TCP segmentation
	// offload packet counts with all of its segments. The packets waiting
	// for the rate, and for the Delay, share one queue of QueueLimit
	// packets; one that arrives at a full queue is dropped and counted in
	// NetworkProfileStatus.Drops. Zero sets no limit. With a Loss, netem
	// drops first, then delays, then paces what is left. With Direction
	// Outbound it shapes only what the target sends; Inbound and
	// BothDirections apply the same Rate at each peer's endpoint. What an application
	// achieves through it is less, and is for the caller to measure; the
	// status's Rate and counters are configuration and counts, not a
	// throughput. Before it changes the target, ApplyNetworkProfile adds and
	// removes a netem qdisc with a rate on the loopback of its separate,
	// network-less helper and checks what the kernel reports, so a tc or
	// kernel without netem's rate is refused before the target changes.
	Rate NetworkRate
	// QueueLimit, with a Rate, is the netem queue in packets, from 1 to
	// MaxNetworkQueueLimit; zero means DefaultNetworkQueueLimit.
	QueueLimit int
	// Reorder, when set, sends this percentage of the selected packets at
	// once, ahead of the packets that wait for the Delay, so they arrive out
	// of order. It needs a Delay, which every other selected packet gets, and
	// takes no Jitter, which reorders packets by itself, and no Rate, which
	// the packets sent at once would bypass. netem's gap is 1: every packet
	// may be reordered.
	Reorder NetworkPacketFault
	// Duplicate, when set, sends a second copy of this percentage of the
	// selected packets. iproute2 6.1, the tc of NetemHelperImage, sends a
	// duplicate's correlation only together with a delay's correlation, so
	// with a Duplicate.Correlation the lease passes the delay with a zero
	// correlation (delay 0us 0us 0% without a Delay), the kernel's state
	// without one.
	Duplicate NetworkPacketFault
	// Corrupt, when set, flips one random bit in this percentage of the
	// selected packets, within the part of the packet that the kernel holds
	// in its first buffer: the headers, and the first payload bytes when they
	// are there too. netem first computes a checksum that the device would
	// have offloaded, so the receiver's checksum check sees the flipped bit,
	// and splits a segmentation offload packet, corrupting one segment.
	// netem decides per queued packet, for every fault: a percentage of
	// packets is not a percentage of TCP segments.
	Corrupt NetworkPacketFault
}

// NetworkDirection is the side of a profile's selected paths that it shapes.
// The netem helper shapes only what an endpoint sends, so the other side of a
// path is shaped at the peer's endpoint: for Inbound and BothDirections, every
// selected peer address must belong to a running container attached to the
// same bridge, and the lease applies the same profile there, selecting the
// packets that the peer sends to the target's address of that family. A
// peer's Port then selects the TCP source port of what the peer sends, so
// both directions of a conversation with one of the peer's ports, such as a
// Messenger port of an OSD, are selected by the same NetworkPeer.
type NetworkDirection int

const (
	// Outbound shapes what the target sends.
	Outbound NetworkDirection = iota
	// Inbound shapes what the selected peers send to the target, at each
	// peer's endpoint; nothing is applied to the target's own endpoint.
	Inbound
	// BothDirections shapes both, with one lease on the target's endpoint
	// and one on each peer's.
	BothDirections
)

func (d NetworkDirection) outbound() bool { return d == Outbound || d == BothDirections }
func (d NetworkDirection) inbound() bool  { return d == Inbound || d == BothDirections }

// reversed is the same direction seen from the other end of the path.
func (d NetworkDirection) reversed() NetworkDirection {
	switch d {
	case Outbound:
		return Inbound
	case Inbound:
		return Outbound
	default:
		return d
	}
}

// String names the direction.
func (d NetworkDirection) String() string {
	switch d {
	case Outbound:
		return "outbound"
	case Inbound:
		return "inbound"
	case BothDirections:
		return "both directions"
	}
	return fmt.Sprintf("NetworkDirection(%d)", int(d))
}

// NetworkPhase is the part of a TCP connection that a profile shapes.
type NetworkPhase int

const (
	// AllPackets shapes every selected packet.
	AllPackets NetworkPhase = iota
	// ConnectionSetup shapes only the selected TCP segments with SYN set:
	// connection attempts, and the SYN-ACK that answers a peer's attempt.
	// Established connections keep their packets unshaped, so with a Loss of
	// 100 every session that exists stays up while every new connection,
	// reconnect included, fails on that path. Its u32 key sits at the TCP
	// flags of a header directly after a base IP header, like the port keys.
	ConnectionSetup
)

// String names the phase.
func (p NetworkPhase) String() string {
	switch p {
	case AllPackets:
		return "all packets"
	case ConnectionSetup:
		return "connection setup"
	}
	return fmt.Sprintf("NetworkPhase(%d)", int(p))
}

// NetworkPeer selects the packets that a profile's target sends to Addr, an
// IPv4 address or, for an endpoint that has one, an IPv6 address. With a
// Port, only TCP packets to that destination port are selected; an IPv6
// packet with extension headers before its TCP header is not.
type NetworkPeer struct {
	Addr netip.Addr
	Port uint16
}

// selection is the profile's peers: Peer and PeerPort as one entry, or Peers.
func (d NetworkProfile) selection() []NetworkPeer {
	if d.Peer.IsValid() {
		return []NetworkPeer{{Addr: d.Peer, Port: d.PeerPort}}
	}
	return slices.Clone(d.Peers)
}

// ApplyNetworkProfile applies netem shaping to the packets that target sends
// through its endpoint on the plane's bridge, below Ceph.
// It is an opt-in extension: profile.HelperImage names the netem helper, which
// runs in the target's network namespace with NET_ADMIN, while the target
// keeps its own image and capabilities. The target is an owned daemon or a
// caller-owned container attached to that bridge; host-network clusters,
// stopped or paused targets and targets that share another container's
// network namespace are refused. With a Peer or Peers, only the packets to
// those peers are shaped, through one prio root, one netem child and one u32
// filter per peer, all owned by the one lease: to cut a daemon's paths to
// several peers at once, list them in one profile. A Rate limits the bandwidth
// of the same packets in the same netem qdisc, alone or with a Delay and a
// Loss. Reorder, Duplicate and Corrupt add netem's packet faults to the same
// qdisc: a Reorder with a Delay and without Jitter or a Rate, a Duplicate or
// a Corrupt with any of the others.
//
// Before it changes anything, it checks the helper image against the netem
// contract, NET_ADMIN and the kernel's netem, with a Rate netem's rate in tc
// and the kernel, with a packet fault that fault in tc and the kernel, and
// with peers its prio qdisc and u32 classifier, in a
// separate helper without a network, and returns ErrNetemImageUnsupported,
// ErrNetemPermissionDenied or
// ErrNetemKernelUnsupported. It refuses an interface whose root qdisc is not
// the kernel's default and a target that already has a profile on that bridge.
// A missing HelperImage is ceph.ErrImageCapability. A running bridge
// target whose engine omits NetworkSettings.SandboxID cannot be tracked
// across changes and returns ceph.ErrEnvironmentUnavailable. Host, none
// and shared container network modes return ceph.ErrInvalidRequest, as do
// other target and qdisc refusals. A tc command that fails otherwise is
// a *ceph.NativeFailure.
//
// The profile lasts until Restore, or until the target stops or leaves the
// bridge, which removes its interface. Terminate restores profiles that are
// still held; restore a caller-owned target's profile before removing it.
//
// With a Peer or Peers the lease owns a prio root qdisc whose third band
// leads to the netem child, and one u32 filter per peer that sends its
// packets there; every priority maps to the first band, so nothing else is
// shaped. IPv4 peers' filters are in preference 10 and u32 table 800:, with
// handles 800::1, 800::2 and so on in the given order; IPv6 peers' are in
// the next preference and table (11 and 801: after IPv4 peers, otherwise 10
// and 800:). They are added root first and filters last, so no packet is
// shaped before the hierarchy is complete.
//
// Direction Inbound or BothDirections also shapes what each selected peer
// sends to the target: every peer address is resolved to the running
// container that has it on the bridge, before anything changes, and the same
// profile is applied to that container's endpoint, selecting the target's
// address of the peer's family and the peer's port as a TCP source port. One
// lease per peer container is in the returned lease's PeerLeases, each reserved
// and restored by Terminate on its own as well; with Inbound alone nothing is
// applied to the target. Phase ConnectionSetup adds a u32 key on the TCP SYN
// bit to every filter, so only connection setup is shaped.
//
// TCP absorbs packet faults before Ceph sees them: the receiver reorders
// segments back, discards duplicates (answering with a D-SACK) and drops a
// segment whose checksum fails, which the sender retransmits. A Ceph
// operation that returns the right bytes therefore does not show that a
// packet was altered; read the receiver's kernel counters for the transport
// effect.
//
//purpose:condition
func ApplyNetworkProfile(ctx context.Context, c *ceph.Container, target testcontainers.Container, profile NetworkProfile) (*NetworkProfileLease, error) {
	return applyNetworkProfile(ctx, c, target, profile, nil)
}

func applyNetworkProfile(ctx context.Context, c *ceph.Container, target testcontainers.Container, profile NetworkProfile, backend netemBackend) (*NetworkProfileLease, error) {
	if err := requireCluster(c, "a network profile"); err != nil {
		return nil, err
	}
	if backend == nil {
		backend = dockerNetemBackend{label: faulthook.OwnedLabel(c)}
	}
	if err := validateNetworkProfile(profile); err != nil {
		return nil, err
	}
	if target == nil || target.GetContainerID() == "" {
		return nil, nshelper.InvalidRequest("network profile requires a container")
	}
	name, err := admitNetworkProfileTarget(ctx, c, target, profile.Plane)
	if err != nil {
		return nil, err
	}
	// Each endpoint's lease is reserved and held for Terminate on its own,
	// so a profile on a peer's endpoint is restored even when the lease that
	// lists it is lost.
	hold := func(id string, apply func() (*NetworkProfileLease, error)) (*NetworkProfileLease, error) {
		return holdEndpoint(ctx, c, name, id, apply)
	}
	return applyDirectedProfile(ctx, backend, target.GetContainerID(), name, profile, hold)
}

// ApplyLinkProfile applies the same netem profile on another bridge than the
// cluster's planes, for fixtures that own one, such as the private HTTP
// bridge between the gateways of an RGW multisite: it shapes the
// packets that ctr sends through its endpoint on the bridge named network.
// Like InterruptLink, the caller owns ctr, the network and the returned
// lease, and restores the lease before it removes either: no cluster's
// Terminate knows it. profile.Plane stays empty; every other field, check and
// error is that of ApplyNetworkProfile, and a network that is not a bridge
// is refused.
//
//purpose:condition
func ApplyLinkProfile(ctx context.Context, ctr testcontainers.Container, network string, profile NetworkProfile) (*NetworkProfileLease, error) {
	return applyLinkProfile(ctx, dockerNetemBackend{}, ctr, network, profile)
}

func applyLinkProfile(ctx context.Context, backend netemBackend, ctr testcontainers.Container, network string, profile NetworkProfile) (*NetworkProfileLease, error) {
	if err := validateProfile(profile, false); err != nil {
		return nil, err
	}
	switch {
	case ctr == nil || ctr.GetContainerID() == "":
		return nil, nshelper.InvalidRequest("network profile requires a container")
	case strings.TrimSpace(network) == "":
		return nil, nshelper.InvalidRequest("a link profile requires a network name")
	}
	return applyDirectedProfile(ctx, backend, ctr.GetContainerID(), network, profile,
		func(_ string, apply func() (*NetworkProfileLease, error)) (*NetworkProfileLease, error) {
			return apply()
		})
}

// ApplyZoneProfile applies netem shaping at the boundary of a cluster with
// zones (ceph.WithZoneConfig): to the packets that leave zone on profile.Plane,
// which the zone's router forwards and only those. Every other zone's traffic,
// and traffic within any zone, keeps its path. To delay or cut both
// directions between two zones, apply a profile to each zone; one lease per
// router and plane never shapes a packet twice, and the router's counters
// attribute each direction. A Loss of 100 partitions the boundary in that
// direction. With a Peer or Peers only the packets to those addresses are
// shaped, as by ApplyNetworkProfile. The direction is the zone's egress, so
// Direction must stay Outbound.
//
// It refuses a cluster without zones, an unknown zone or plane, and, while
// any container on the bridge of any configured plane, not only profile.Plane,
// is neither a router nor a member enrolled for its current start, the
// shaping itself: such a container would reach the other zones directly (see
// ceph.ZoneLayout.Unzoned). The
// helper checks, the refusals and the errors are those of
// ApplyNetworkProfile, and so are the lease and its restoration: Terminate
// restores a held lease first, before the boundary is released.
//
//purpose:condition
func ApplyZoneProfile(ctx context.Context, c *ceph.Container, zone string, profile NetworkProfile) (*NetworkProfileLease, error) {
	if err := requireCluster(c, "a zone profile"); err != nil {
		return nil, err
	}
	if err := validateNetworkProfile(profile); err != nil {
		return nil, err
	}
	if profile.Direction != Outbound {
		return nil, nshelper.InvalidRequest("a zone profile shapes the zone's egress: Direction must be Outbound, apply a profile to the other zone for its direction")
	}
	router, name, err := faulthook.ZoneRouter(ctx, c, zone, profile.Plane)
	if err != nil {
		return nil, err
	}
	backend := dockerNetemBackend{label: faulthook.OwnedLabel(c)}
	return holdEndpoint(ctx, c, name, router.GetContainerID(), func() (*NetworkProfileLease, error) {
		return applyEndpointProfile(ctx, backend, router.GetContainerID(), name, profile, false)
	})
}
