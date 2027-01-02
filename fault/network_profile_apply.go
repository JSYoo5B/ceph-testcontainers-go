package fault

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// holdEndpoint reserves the endpoint of container id on the cluster's bridge
// name, applies its lease and keeps the lease for Terminate. When Terminate
// overtook the apply, it did not see the lease, which is restored here.
func holdEndpoint(ctx context.Context, c *ceph.Container, name, id string, apply func() (*NetworkProfileLease, error)) (*NetworkProfileLease, error) {
	token, err := reserveNetworkProfile(ctx, c, name, id)
	if err != nil {
		return nil, err
	}
	lease, err := apply()
	if closed := settleNetworkProfile(c, token, lease); closed && lease != nil {
		native, _ := faulthook.Terminated()
		return lease, errors.Join(err, native, lease.Restore(ctx))
	}
	return lease, err
}

// endpointHold applies one endpoint's lease: for a cluster's planes it
// reserves the endpoint and keeps the lease for Terminate, for a link it
// only applies it.
type endpointHold func(id string, apply func() (*NetworkProfileLease, error)) (*NetworkProfileLease, error)

// inboundPeer is one selected peer's endpoint for Inbound: the container
// that has the peer's addresses on the network, and the target's addresses
// with the peers' ports, which select what that peer sends to the target.
type inboundPeer struct {
	id    string
	peers []NetworkPeer
}

// applyDirectedProfile applies profile in its Direction: on the target's
// endpoint for Outbound, on each selected peer's endpoint for Inbound, and
// on both for BothDirections. Every peer is resolved before anything is
// applied, so a peer that is not a container on the network changes
// nothing. A non-nil lease returned with an error must be restored.
func applyDirectedProfile(ctx context.Context, backend netemBackend, id, network string, profile NetworkProfile, hold endpointHold) (*NetworkProfileLease, error) {
	var inbound []inboundPeer
	var state nshelper.Target
	if profile.Direction.inbound() {
		var err error
		if state, inbound, err = planInbound(ctx, backend, id, network, profile); err != nil {
			return nil, err
		}
	}
	var top *NetworkProfileLease
	if profile.Direction.outbound() {
		lease, err := hold(id, func() (*NetworkProfileLease, error) {
			return applyEndpointProfile(ctx, backend, id, network, profile, false)
		})
		if lease == nil || err != nil {
			return lease, err
		}
		top = lease
	} else {
		top = newNetworkProfileLease(backend, nil, id, network, state, "", profile.selection(), profile)
		top.shapes = false
	}
	top.Direction = profile.Direction
	for _, peer := range inbound {
		peerProfile := profile
		peerProfile.Direction, peerProfile.Peer, peerProfile.PeerPort, peerProfile.Peers = Outbound, netip.Addr{}, 0, peer.peers
		lease, err := hold(peer.id, func() (*NetworkProfileLease, error) {
			return applyEndpointProfile(ctx, backend, peer.id, network, peerProfile, true)
		})
		if lease != nil {
			top.addPeerLease(lease)
		}
		if err != nil {
			if !top.shapes && lease == nil && len(top.peerLeases()) == 0 {
				return nil, err
			}
			return top, err
		}
	}
	return top, nil
}

// planInbound resolves every selected peer address to the container that
// has it on network, and lists, per container in the order of their first
// peer, the target's address of each peer's family with that peer's port.
// A peer address that no running container on the network has, or that is
// the target's own, is refused, as is an IPv6 peer of a target without an
// IPv6 address.
func planInbound(ctx context.Context, backend netemBackend, id, network string, profile NetworkProfile) (nshelper.Target, []inboundPeer, error) {
	state, err := backend.target(ctx, id, network)
	if err != nil {
		return nshelper.Target{}, nil, faulthook.ClassifyDocker(ctx, fmt.Errorf("inspect the network profile target: %w", err))
	}
	if err := admitNetemTarget(state); err != nil {
		return nshelper.Target{}, nil, err
	}
	endpoints, err := backend.endpoints(ctx, network)
	if err != nil {
		return nshelper.Target{}, nil, faulthook.ClassifyDocker(ctx, fmt.Errorf("inspect the endpoints of %s: %w", network, err))
	}
	var plan []inboundPeer
	for _, peer := range profile.selection() {
		owner, ok := endpoints[peer.Addr]
		switch {
		case !ok:
			return nshelper.Target{}, nil, nshelper.InvalidRequest("network profile peer %s is not the address of a running container on %s: %v is shaped at the peer's endpoint", peer.Addr, network, profile.Direction)
		case owner == id:
			return nshelper.Target{}, nil, nshelper.InvalidRequest("network profile peer %s is the target's own address", peer.Addr)
		}
		address := state.Address
		if peer.Addr.Is6() {
			if address = state.Address6; !address.IsValid() {
				return nshelper.Target{}, nil, nshelper.InvalidRequest("network profile peer %s is IPv6, and the target has no IPv6 address on %s", peer.Addr, network)
			}
		}
		i := slices.IndexFunc(plan, func(p inboundPeer) bool { return p.id == owner })
		if i < 0 {
			plan, i = append(plan, inboundPeer{id: owner}), len(plan)
		}
		selected := NetworkPeer{Addr: address, Port: peer.Port}
		if !slices.Contains(plan[i].peers, selected) {
			plan[i].peers = append(plan[i].peers, selected)
		}
	}
	return state, plan, nil
}

// admitNetworkProfileTarget returns the bridge of plane, after checking that
// the cluster is open and on bridges and that target is attached to it.
func admitNetworkProfileTarget(ctx context.Context, c *ceph.Container, target testcontainers.Container, plane ceph.NetworkPlane) (string, error) {
	var closed, hostNetwork, owned bool
	var name string
	err := faulthook.WithTopology(ctx, c, func() error {
		facts, factsErr := ceph.FactsOf(c)
		if factsErr != nil {
			return factsErr
		}
		closed, hostNetwork = faulthook.Closed(c), facts.UsesHostNetwork
		name = facts.NetworkName
		if plane == ceph.ClusterNetworkPlane {
			name = facts.ClusterNetworkName
		}
		var ownsErr error
		owned, ownsErr = faulthook.Owns(ctx, c, target.GetContainerID())
		if ownsErr != nil {
			return fmt.Errorf("resolve the network profile target's ownership: %w", ownsErr)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	_, terminated := faulthook.Terminated()
	switch {
	case closed:
		return "", terminated
	case hostNetwork:
		return "", nshelper.InvalidRequest("network profile requires a bridge cluster: a profile on a host network would shape the host")
	case name == "":
		return "", nshelper.InvalidRequest("Ceph bridge is not initialized")
	}
	if !owned {
		attached, err := target.Networks(ctx)
		if err != nil {
			return "", faulthook.ClassifyDocker(ctx, fmt.Errorf("inspect the container's networks: %w", err))
		}
		if !slices.Contains(attached, name) {
			return "", nshelper.InvalidRequest("the container is not attached to Ceph network %s", name)
		}
	}
	return name, nil
}

// reserveNetworkProfile reserves the endpoint of container id on the bridge
// name until settleNetworkProfile.
func reserveNetworkProfile(ctx context.Context, c *ceph.Container, name, id string) (faulthook.Token, error) {
	_, terminated := faulthook.Terminated()
	var token faulthook.Token
	err := faulthook.WithTopology(ctx, c, func() error {
		if faulthook.Closed(c) {
			return terminated
		}
		var reserveErr error
		token, _, reserveErr = faulthook.Reserve(ctx, c, faulthook.NetworkProfile, name+"/"+id)
		return reserveErr
	})
	return token, err
}

// settleNetworkProfile keeps a returned lease for Terminate, or frees the
// reservation when there is none. It reports whether Terminate has started.
func settleNetworkProfile(c *ceph.Container, token faulthook.Token, lease *NetworkProfileLease) (closed bool) {
	faulthook.WithTopologyNoContext(c, func() {
		held := faulthook.Held{}
		if lease != nil {
			lease.release = func() { faulthook.WithTopologyNoContext(c, func() { faulthook.Release(c, token) }) }
			held = faulthook.Held{Handle: lease, Undo: lease.Restore}
		}
		// token came from this cluster's reservation; no arbitrary token is accepted.
		closed, _ = faulthook.Settle(c, token, held)
	})
	return closed
}

// applyEndpointProfile checks the helper and the target, then applies the profile.
// It returns a lease whenever the change may have reached the kernel.
// With source, each peer's port is the TCP source port of what the
// endpoint sends: the lease shapes a peer's side of an Inbound profile.
func applyEndpointProfile(ctx context.Context, backend netemBackend, id, network string, profile NetworkProfile, source bool) (*NetworkProfileLease, error) {
	state, peers, imageID, err := admitEndpointProfile(ctx, backend, id, network, profile, source)
	if err != nil {
		return nil, err
	}
	// The checked image's ID, not its tag, which may move.
	helper, err := startNetemHelper(ctx, backend, imageID, container.NetworkMode("container:"+id))
	if err != nil {
		return nil, err
	}
	lease := newNetworkProfileLease(backend, helper, id, network, state, imageID, peers, profile)
	lease.SourcePorts, lease.shape.Match.Source = source, source
	if err := lease.locate(ctx, state); err != nil {
		return lease.discard(ctx, err)
	}
	lease.pickHandles()
	if keep, err := lease.runSteps(ctx, lease.shape.Steps(lease.Interface, lease.params.Arguments())); err != nil {
		if !keep {
			return lease.discard(ctx, err)
		}
		return lease, err
	}
	return lease, lease.verifyApplied(ctx)
}

// admitEndpointProfile checks the target's endpoint, that every IPv6 peer has an
// IPv6 target address, and the helper image, before anything is started. It
// returns the target, the selected peers and the checked image's ID.
func admitEndpointProfile(ctx context.Context, backend netemBackend, id, network string, profile NetworkProfile, source bool) (nshelper.Target, []NetworkPeer, string, error) {
	state, err := backend.target(ctx, id, network)
	if err != nil {
		return nshelper.Target{}, nil, "", faulthook.ClassifyDocker(ctx, fmt.Errorf("inspect the network profile target: %w", err))
	}
	if err := admitNetemTarget(state); err != nil {
		return nshelper.Target{}, nil, "", err
	}
	peers := profile.selection()
	for _, peer := range peers {
		if peer.Addr.Is6() && !state.Address6.IsValid() {
			return nshelper.Target{}, nil, "", nshelper.InvalidRequest("network profile peer %s is IPv6, and the target has no IPv6 address on %s", peer.Addr, network)
		}
	}
	imageID, err := preflightNetem(ctx, backend, profile.HelperImage, netem.Preflight{Rate: profile.Rate > 0,
		Faults: profile.params().Requested(), Peers: len(peers) > 0, Match: netem.Match{Source: source, Setup: profile.Phase == ConnectionSetup}})
	if err != nil {
		return nshelper.Target{}, nil, "", err
	}
	return state, peers, imageID, nil
}

// params is the profile's netem qdisc, with the queue limit of a Rate
// resolved.
func (d NetworkProfile) params() netem.Params {
	params := netem.Params{Delay: d.Delay, Jitter: d.Jitter, Loss: d.Loss,
		Reorder: netem.Fault(d.Reorder), Duplicate: netem.Fault(d.Duplicate), Corrupt: netem.Fault(d.Corrupt)}
	if d.Rate > 0 {
		params.Rate, params.Limit = uint64(d.Rate), d.QueueLimit
		if params.Limit == 0 {
			params.Limit = DefaultNetworkQueueLimit
		}
	}
	return params
}

// netemPeers converts a selection for internal/netem.
func netemPeers(peers []NetworkPeer) []netem.Peer {
	converted := make([]netem.Peer, len(peers))
	for i, peer := range peers {
		converted[i] = netem.Peer(peer)
	}
	return converted
}

// admitNetemTarget refuses targets whose namespace the helper cannot join.
func admitNetemTarget(state nshelper.Target) error {
	return nshelper.Admit(state, "network profile", "the container", func(state nshelper.Target) error {
		if !state.Address.Is4() || state.MAC == "" {
			return nshelper.InvalidRequest("network profile requires an IPv4 endpoint with a MAC address")
		}
		return nil
	})
}
