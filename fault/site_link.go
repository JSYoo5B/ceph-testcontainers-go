package fault

import (
	"context"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/testcontainers/testcontainers-go"
)

// ReplicationPath selects a mirror daemon and the cluster whose public
// bridge it joins, or the two gateways on one multisite HTTP bridge.
// Home is the daemon's resident cluster. For RGW use Fixture.ZonePath.
type ReplicationPath struct {
	Home, Peer  *ceph.Container
	Daemon      testcontainers.Container
	PeerGateway testcontainers.Container
	HTTPNetwork string
}

// SiteLink names both ends and all selected replication paths. A path may
// start at either end. Direction always follows packets from From to To.
type SiteLink struct {
	From, To Site
	Paths    []ReplicationPath
}

// SiteLinkLease lists the selected sending endpoints and their destination
// filters. Keep the attachment set fixed until Restore.
type SiteLinkLease struct {
	Profiles []*NetworkProfileLease
	effects  ZoneLease
}

// Restore removes all owned profiles, retrying incomplete removals.
//
//purpose:condition,lifetime
func (l *SiteLinkLease) Restore(ctx context.Context) error {
	if l == nil {
		return nil
	}
	return l.effects.Restore(ctx)
}

type siteSender struct {
	cluster     *ceph.Container
	id, network string
}

// sitePlan collects the peers that each sending endpoint of a link shapes.
// backend is the netem backend of one cluster's endpoints.
type sitePlan struct {
	backend func(*ceph.Container) netemBackend
	peers   map[siteSender][]NetworkPeer
}

func (p sitePlan) inspect(ctx context.Context, s siteSender) (nshelper.Target, error) {
	state, err := p.backend(s.cluster).target(ctx, s.id, s.network)
	return state, s.check(ctx, state, err)
}

func (s siteSender) check(ctx context.Context, state nshelper.Target, err error) error {
	if err != nil {
		return faulthook.ClassifyDocker(ctx, fmt.Errorf("inspect site endpoint %s on %s: %w", s.id, s.network, err))
	}
	if err := admitNetemTarget(state); err != nil {
		return fmt.Errorf("site endpoint %s on %s: %w", s.id, s.network, err)
	}
	return nil
}

func (p sitePlan) add(ctx context.Context, sender, receiver siteSender) error {
	state, err := p.inspect(ctx, receiver)
	if err != nil {
		return err
	}
	peer := NetworkPeer{Addr: state.Address}
	if !slices.Contains(p.peers[sender], peer) {
		p.peers[sender] = append(p.peers[sender], peer)
	}
	return nil
}

func siteRoster(ctx context.Context, c *ceph.Container, mirrorTargets bool) ([]testcontainers.Container, error) {
	var targets []testcontainers.Container
	err := faulthook.WithTopology(ctx, c, func() error {
		var err error
		_, _, targets, err = faulthook.ZoneTargets(ctx, c, "", true, mirrorTargets)
		return err
	})
	return targets, err
}

func (path ReplicationPath) plan(ctx context.Context, p sitePlan, direction NetworkDirection) error {
	if path.Daemon == nil {
		return nshelper.InvalidRequest("missing replication daemon")
	}
	daemonID := path.Daemon.GetContainerID()
	home, err := siteRoster(ctx, path.Home, false)
	if err != nil {
		return err
	}
	peers, err := siteRoster(ctx, path.Peer, path.PeerGateway == nil)
	if err != nil {
		return err
	}
	owns := func(roster []testcontainers.Container, id string) bool {
		return slices.ContainsFunc(roster, func(c testcontainers.Container) bool { return c.GetContainerID() == id })
	}
	if !owns(home, daemonID) {
		return nshelper.InvalidRequest("replication daemon is not resident at its declared home")
	}
	network := path.HTTPNetwork
	if path.PeerGateway != nil {
		peerID := path.PeerGateway.GetContainerID()
		homeFacts, _ := ceph.FactsOf(path.Home)
		peerFacts, _ := ceph.FactsOf(path.Peer)
		if network == "" || network == homeFacts.NetworkName || network == peerFacts.NetworkName || !owns(peers, peerID) {
			return nshelper.InvalidRequest("missing peer gateway or HTTP bridge")
		}
		bound, err := faulthook.CheckMultisite(ctx, path.Daemon, faulthook.MultisiteLink{
			Home: path.Home, Peer: path.Peer, Network: network,
			Sender: daemonID, Receiver: peerID,
		})
		if err != nil {
			return err
		}
		if !bound {
			return nshelper.InvalidRequest("RGW site links require a multisite ZonePath")
		}
		return p.connect(ctx, siteSender{path.Home, daemonID, network}, siteSender{path.Peer, peerID, network}, direction)
	}
	if !faulthook.MirrorPeer(path.Home, path.Peer, daemonID) {
		return nshelper.InvalidRequest("missing mirror peer relationship")
	}
	if network != "" {
		return nshelper.InvalidRequest("HTTP bridge requires a gateway pair")
	}
	facts, _ := ceph.FactsOf(path.Peer)
	network = facts.NetworkName
	if len(peers) == 0 {
		return nshelper.InvalidRequest("no replication targets")
	}
	a := siteSender{path.Home, daemonID, network}
	for _, ctr := range peers {
		b := siteSender{path.Peer, ctr.GetContainerID(), network}
		if err := p.connect(ctx, a, b, direction); err != nil {
			return err
		}
	}
	return nil
}

func (p sitePlan) connect(ctx context.Context, a, b siteSender, direction NetworkDirection) error {
	if direction.outbound() {
		if err := p.add(ctx, a, b); err != nil {
			return err
		}
	}
	if direction.inbound() {
		return p.add(ctx, b, a)
	}
	return nil
}

// ApplySiteLinkProfile shapes selected replication paths on IPv4 bridges.
// Outbound means From to To, including replies. Rate is per sending interface.
// Each sending interface accepts at most MaxNetworkPeers distinct peers.
// Restore every non-nil lease, including on error. Restore before adding or
// restarting daemons, then take a new snapshot.
//
//purpose:condition
func ApplySiteLinkProfile(ctx context.Context, link SiteLink, profile NetworkProfile) (*SiteLinkLease, error) {
	return applySiteLinkProfile(ctx, link, profile, func(c *ceph.Container) netemBackend {
		return dockerNetemBackend{label: faulthook.OwnedLabel(c)}
	})
}

func applySiteLinkProfile(ctx context.Context, link SiteLink, profile NetworkProfile, backend func(*ceph.Container) netemBackend) (*SiteLinkLease, error) {
	if err := validateSites(link.From, link.To); err != nil {
		return nil, err
	}
	if len(link.Paths) == 0 || profile.Peer.IsValid() || profile.Peers != nil || profile.PeerPort != 0 || profile.Direction < Outbound || profile.Direction > BothDirections {
		return nil, nshelper.InvalidRequest("site link requires paths and selects its own peers")
	}
	plan := sitePlan{backend: backend, peers: map[siteSender][]NetworkPeer{}}
	for _, path := range link.Paths {
		direction := profile.Direction
		switch {
		case slices.Contains(link.From, path.Home) && slices.Contains(link.To, path.Peer):
		case slices.Contains(link.From, path.Peer) && slices.Contains(link.To, path.Home):
			direction = direction.reversed()
		default:
			return nil, nshelper.InvalidRequest("path must cross the declared sites")
		}
		if err := path.plan(ctx, plan, direction); err != nil {
			return nil, err
		}
	}
	profile.Direction = Outbound
	for s, peers := range plan.peers {
		profile.Peers = peers
		if err := validateProfile(profile, false); err != nil {
			return nil, err
		}
		if _, err := plan.inspect(ctx, s); err != nil {
			return nil, err
		}
	}
	var lease *SiteLinkLease
	for s, peers := range plan.peers {
		profile.Peers = peers
		part, err := holdEndpoint(ctx, s.cluster, s.network, s.id, func() (*NetworkProfileLease, error) {
			return applyEndpointProfile(ctx, backend(s.cluster), s.id, s.network, profile, false)
		})
		if part != nil {
			if lease == nil {
				lease = &SiteLinkLease{}
			}
			lease.Profiles = append(lease.Profiles, part)
			lease.effects.undo = append(lease.effects.undo, part.Restore)
		}
		if err != nil {
			return lease, err
		}
	}
	return lease, nil
}
