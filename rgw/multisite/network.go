package multisite

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// InterruptZoneLink disconnects a gateway from the private multisite HTTP
// bridge. Its local Ceph/S3 endpoint stays attached, allowing local operations
// while cross-zone synchronization is interrupted. Restore reconnects the
// original peer IP/aliases; realm/period membership is unchanged.
//
//purpose:condition
func (f *Fixture) InterruptZoneLink(ctx context.Context, zoneName string) (*fault.NetworkInterruption, error) {
	if f == nil {
		return nil, servicehook.Invalid(errors.New("RGW multisite is unavailable"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	defer f.topologyMu.Unlock()
	if f.closed || f.httpNetwork == nil {
		return nil, servicehook.Invalid(errors.New("zone link interruption requires a live bridge RGW topology"))
	}
	for _, zone := range f.zoneStates() {
		if zone.Name == zoneName && zone.Gateway != nil {
			return multicluster.InterruptOwnedPeerLink(ctx, &f.owned, zone.Gateway, f.httpNetwork.Name, nil, nil)
		}
	}
	return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s is not owned", zoneName))
}

// ApplyZoneLinkProfile applies netem shaping, below RGW, to packets that the
// gateway of zoneName sends to the gateway of peerZone on the private
// multisite bridge: to the peer gateway's bridge address and the port of its
// peer endpoint. Those carry the requests that zoneName makes of peerZone,
// its sync reads and its notifications. Connections that peerZone opens to
// zoneName answer from zoneName's own port and stay unselected, so peerZone
// keeps syncing from zoneName; the zones' local endpoints and other links
// are untouched. It is fault.ApplyLinkProfile with the opt-in netem helper:
// profile names the helper and shaping fields, and leaves Plane,
// Peer, PeerPort and Peers empty, which the fixture fills in. The fixture
// accepts only Direction Outbound; applying Inbound or BothDirections would
// shape the peer endpoint instead of the named zone's outbound requests. The
// fixture restores the lease when it terminates; restore it earlier to end the fault.
//
//purpose:condition
func (f *Fixture) ApplyZoneLinkProfile(ctx context.Context, zoneName, peerZone string, profile fault.NetworkProfile) (*fault.NetworkProfileLease, error) {
	if f == nil {
		return nil, servicehook.Invalid(errors.New("RGW multisite is unavailable"))
	}
	if profile.Direction != fault.Outbound {
		return nil, servicehook.Invalid(errors.New("RGW zone link profiles shape only the named zone's outbound traffic; Direction must be Outbound"))
	}
	if profile.Plane != "" || profile.Peer.IsValid() || profile.PeerPort != 0 || profile.Peers != nil {
		return nil, servicehook.Invalid(errors.New("a zone link profile selects its own network and peer; leave Plane, Peer, PeerPort and Peers empty"))
	}
	if zoneName == peerZone {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s has no link to itself", zoneName))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	defer f.topologyMu.Unlock()
	if f.closed || f.httpNetwork == nil {
		return nil, servicehook.Invalid(errors.New("a zone link profile requires a live bridge RGW topology"))
	}
	var zone, peer *rgwZoneState
	for _, state := range f.zoneStates() {
		switch {
		case state.Gateway == nil:
		case state.Name == zoneName:
			zone = state
		case state.Name == peerZone:
			peer = state
		}
	}
	if zone == nil || peer == nil {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zones %s and %s are not both owned with a gateway", zoneName, peerZone))
	}
	endpoint, err := url.Parse(peer.PeerEndpoint)
	if err != nil || endpoint.Port() == "" {
		return nil, fmt.Errorf("RGW zone %s has no peer endpoint with a port: %q", peerZone, peer.PeerEndpoint)
	}
	port, err := strconv.ParseUint(endpoint.Port(), 10, 16)
	if err != nil {
		return nil, fmt.Errorf("RGW zone %s peer endpoint %q: %w", peerZone, peer.PeerEndpoint, err)
	}
	inspection, err := peer.Gateway.Inspect(ctx)
	if err != nil {
		return nil, fmt.Errorf("inspect the gateway of RGW zone %s: %w", peerZone, faulthook.ClassifyDocker(ctx, err))
	}
	var address netip.Addr
	if inspection.NetworkSettings != nil {
		if bridge := inspection.NetworkSettings.Networks[f.httpNetwork.Name]; bridge != nil {
			address = bridge.IPAddress
		}
	}
	if !address.IsValid() {
		return nil, fmt.Errorf("the gateway of RGW zone %s has no address on the multisite bridge %s", peerZone, f.httpNetwork.Name)
	}
	profile.Peers = []fault.NetworkPeer{{Addr: address, Port: uint16(port)}}
	lease, err := fault.ApplyLinkProfile(ctx, zone.Gateway, f.httpNetwork.Name, profile)
	if lease != nil {
		f.owned.AddCleanup("restore RGW zone link profile", lease.Restore)
	}
	return lease, err
}

// ZonePath selects both gateways on the private HTTP bridge for a site
// link. The two zone names identify endpoints, independent of site membership.
//
//purpose:handoff
func (f *Fixture) ZonePath(ctx context.Context, home, peer string) (fault.ReplicationPath, error) {
	var path fault.ReplicationPath
	if f == nil || home == peer {
		return path, servicehook.Invalid(errors.New("expected distinct multisite zones"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return path, err
	}
	defer f.topologyMu.Unlock()
	if f.closed || f.httpNetwork == nil {
		return path, servicehook.Invalid(errors.New("expected live multisite HTTP bridge"))
	}
	for _, z := range f.zoneStates() {
		if z.Gateway == nil {
			continue
		}
		switch z.Name {
		case home:
			path.Home = z.cluster
			path.Daemon = z.Gateway.Container
		case peer:
			path.Peer = z.cluster
			path.PeerGateway = z.Gateway.Container
		}
	}
	if path.Home == nil || path.Peer == nil || path.Daemon == nil || path.PeerGateway == nil {
		return fault.ReplicationPath{}, servicehook.Invalid(errors.New("missing multisite gateway"))
	}
	path.HTTPNetwork = f.httpNetwork.Name
	selected := faulthook.MultisiteLink{
		Home: path.Home, Peer: path.Peer, Network: path.HTTPNetwork,
		Sender: path.Daemon.GetContainerID(), Receiver: path.PeerGateway.GetContainerID(),
	}
	path.Daemon = faulthook.BindMultisite(path.Daemon, func(ctx context.Context, requested faulthook.MultisiteLink) error {
		if requested != selected {
			return servicehook.Invalid(errors.New("modified RGW zone path"))
		}
		return f.checkZonePath(ctx, home, peer, selected)
	})
	return path, nil
}

// Check both the original enrollment and the current Docker attachments.
// Zone names and bridge names can outlive a particular container or network.
func (f *Fixture) checkZonePath(ctx context.Context, home, peer string, link faulthook.MultisiteLink) error {
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return err
	}
	defer f.topologyMu.Unlock()
	invalid := servicehook.Invalid(errors.New("stale RGW zone path"))
	if f.closed || f.httpNetwork == nil || f.httpNetwork.Name != link.Network || f.httpNetwork.ID == "" {
		return invalid
	}
	found := 0
	for _, z := range f.zoneStates() {
		cluster, id := link.Home, link.Sender
		switch z.Name {
		case home:
		case peer:
			cluster, id = link.Peer, link.Receiver
		default:
			continue
		}
		if z.cluster != cluster || id == "" || f.enrolled[z.Name].id != id || z.Gateway == nil || z.Gateway.Container == nil || z.Gateway.GetContainerID() != id {
			return invalid
		}
		info, err := z.Gateway.Inspect(ctx)
		if err != nil {
			return faulthook.ClassifyDocker(ctx, err)
		}
		if info == nil || info.NetworkSettings == nil {
			return invalid
		}
		endpoint := info.NetworkSettings.Networks[link.Network]
		if endpoint == nil || endpoint.NetworkID != f.httpNetwork.ID {
			return invalid
		}
		found++
	}
	if found != 2 {
		return invalid
	}
	return nil
}
