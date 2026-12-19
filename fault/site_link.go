package fault

import (
	"context"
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
type sitePlan map[siteSender][]NetworkPeer

func (p sitePlan) add(ctx context.Context, sender, receiver siteSender) error {
	backend := dockerNetemBackend{}
	state, err := backend.target(ctx, receiver.id, receiver.network)
	if err != nil {
		return err
	}
	if err := admitNetemTarget(state); err != nil {
		return err
	}
	if !state.Address.Is4() {
		return nshelper.InvalidRequest("missing IPv4 peer attachment")
	}
	peer := NetworkPeer{Addr: state.Address}
	if !slices.Contains(p[sender], peer) {
		p[sender] = append(p[sender], peer)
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
	home, err := siteRoster(ctx, path.Home, false)
	if err != nil {
		return err
	}
	peers, err := siteRoster(ctx, path.Peer, path.PeerGateway == nil)
	if err != nil {
		return err
	}
	owns := func(roster []testcontainers.Container, ctr testcontainers.Container) bool {
		return slices.ContainsFunc(roster, func(c testcontainers.Container) bool { return c.GetContainerID() == ctr.GetContainerID() })
	}
	if !owns(home, path.Daemon) {
		return nshelper.InvalidRequest("replication daemon is not resident at its declared home")
	}
	network := path.HTTPNetwork
	if path.PeerGateway != nil {
		homeFacts, _ := ceph.FactsOf(path.Home)
		peerFacts, _ := ceph.FactsOf(path.Peer)
		if network == "" || network == homeFacts.NetworkName || network == peerFacts.NetworkName || !owns(peers, path.PeerGateway) {
			return nshelper.InvalidRequest("missing peer gateway or HTTP bridge")
		}
		peers = []testcontainers.Container{path.PeerGateway}
	} else {
		if !faulthook.MirrorPeer(path.Home, path.Peer, path.Daemon.GetContainerID()) {
			return nshelper.InvalidRequest("missing mirror peer relationship")
		}
		if network != "" {
			return nshelper.InvalidRequest("HTTP bridge requires a gateway pair")
		}
		facts, _ := ceph.FactsOf(path.Peer)
		network = facts.NetworkName
	}
	if len(peers) == 0 {
		return nshelper.InvalidRequest("no replication targets")
	}
	a := siteSender{path.Home, path.Daemon.GetContainerID(), network}
	for _, ctr := range peers {
		b := siteSender{path.Peer, ctr.GetContainerID(), network}
		if direction.outbound() {
			if err := p.add(ctx, a, b); err != nil {
				return err
			}
		}
		if direction.inbound() {
			if err := p.add(ctx, b, a); err != nil {
				return err
			}
		}
	}
	return nil
}

// ApplySiteLinkProfile shapes selected replication paths on IPv4 bridges.
// Outbound means From to To, including replies. Rate is per sending interface.
// Restore every non-nil lease, including on error. Restore before adding or
// restarting daemons, then take a new snapshot.
//
//purpose:condition
func ApplySiteLinkProfile(ctx context.Context, link SiteLink, profile NetworkProfile) (*SiteLinkLease, error) {
	if err := validateSites(link.From, link.To); err != nil {
		return nil, err
	}
	if len(link.Paths) == 0 || profile.Peer.IsValid() || profile.Peers != nil || profile.PeerPort != 0 || profile.Direction < Outbound || profile.Direction > BothDirections {
		return nil, nshelper.InvalidRequest("site link requires paths and selects its own peers")
	}
	plan := sitePlan{}
	for _, path := range link.Paths {
		direction := profile.Direction
		switch {
		case slices.Contains(link.From, path.Home) && slices.Contains(link.To, path.Peer):
		case slices.Contains(link.From, path.Peer) && slices.Contains(link.To, path.Home):
			if direction != BothDirections {
				direction = Inbound - direction
			}
		default:
			return nil, nshelper.InvalidRequest("path must cross the declared sites")
		}
		if err := path.plan(ctx, plan, direction); err != nil {
			return nil, err
		}
	}
	profile.Direction = Outbound
	backend := dockerNetemBackend{}
	for s, peers := range plan {
		profile.Peers = peers
		if err := validateProfile(profile, false); err != nil {
			return nil, err
		}
		state, err := backend.target(ctx, s.id, s.network)
		if err != nil {
			return nil, err
		}
		if err := admitNetemTarget(state); err != nil {
			return nil, err
		}
	}
	var lease *SiteLinkLease
	for s, peers := range plan {
		profile.Peers = peers
		part, err := holdEndpoint(ctx, s.cluster, s.network, s.id, func() (*NetworkProfileLease, error) {
			return applyEndpointProfile(ctx, backend, s.id, s.network, profile, false)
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
