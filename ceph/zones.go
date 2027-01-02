package ceph

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
)

// ZoneLayout is the zone topology of a cluster from WithZoneConfig, as the
// fixture holds it: the zones with their routers and members, the routes the
// boundary recorded for cleanup, the configured default zone, Ceph's down-reporter policy and
// the containers on the cluster's bridges that belong to no zone.
type ZoneLayout struct {
	// QuorumZone is the configured default, independent of live quorum.
	QuorumZone string
	// Zones are sorted by name.
	Zones []Zone
	// Routes lists the boundary's recorded /32 route intents, sorted by member
	// and destination. Records include installations with uncertain outcomes.
	// Inspect the member's route table or probe traffic for the effective path.
	Routes []ZoneRoute
	// DownReporters is mon_osd_min_down_reporters and ReporterSubtree is
	// mon_osd_reporter_subtree_level. Marking an OSD down through failure
	// reports requires DownReporters distinct ReporterSubtree buckets. A MON
	// can also mark an OSD down after mon_osd_report_timeout without a beacon.
	DownReporters   int
	ReporterSubtree string
	// Unzoned names the containers on the cluster's bridges that are neither
	// a router nor a member whose enrollment for its current start completed.
	// They reach every zone directly, or through the routes a partial
	// enrollment lacks; fault.ApplyZoneProfile refuses to shape while there
	// is one.
	Unzoned []string
}

// Zone is one logical availability zone of a ZoneLayout.
type Zone struct {
	Name string
	// Router forwards what leaves the zone.
	Router ZoneEndpoint
	// Members are sorted by name: mon.<name>, mgr.<name>, osd.<id>, control,
	// the service names of service daemons, and the container name of a
	// container placed with Container.WithZone.
	Members []ZoneEndpoint
	// ReporterSubtrees counts the distinct ReporterSubtree buckets (host by
	// default) of the zone's OSDs; zero when the level is not one of osd,
	// host, rack, zone or root.
	ReporterSubtrees int
}

// ZoneEndpoint is a router or a member on the cluster's bridges.
// ClusterAddress is set only for an endpoint on a separate replication
// bridge: an OSD or a router.
type ZoneEndpoint struct {
	Name, ContainerID             string
	PublicAddress, ClusterAddress netip.Addr
}

// ZoneRoute records an intended route from Member to Destination on Plane
// through Via, the member's zone router. The boundary records the route before
// installation so it can clean up a partial enrollment. The effective route
// can differ after a failed installation or a change by the caller.
type ZoneRoute struct {
	Member           string
	Plane            NetworkPlane
	Destination, Via netip.Addr
}

// WithZone places a container in zone: Container.WithClient and
// ClientConfig.WithIdentity containers, whose post-start enrollment requires
// a zone, and service daemons such as an rgw.Start gateway, which
// otherwise join the quorum zone. Pass it after the attachment option. On
// every start the container is enrolled as a member: a route agent with
// NET_ADMIN joins its network namespace and the boundary installs its routes
// and its peers' routes to it; when it stops they are removed. A start
// fails when its enrollment does, also when a member already has a /32 route
// of its own to an address the boundary routes, which it does not replace.
// Such a container stays in ZoneLayout.Unzoned until a retried Start of it
// completes the enrollment. A cluster without zones refuses it, and so does
// an undeclared zone.
//
//purpose:construction,handoff
func (c *Container) WithZone(zone string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		if c.boundary == nil {
			return invalidRequest("Container.WithZone requires a cluster with WithZoneConfig")
		}
		if !c.settings.zones.declares(zone) {
			return invalidRequest("zone %q is not one of the zones %v", zone, c.settings.zones.names)
		}
		if err := testcontainers.WithLabels(map[string]string{zoneLabel: zone})(req); err != nil {
			return err
		}
		return c.zoneHooks()(req)
	}
}

// zoneMember labels a container that the cluster creates as member name of
// zone and enrolls it on every start. Without zones it changes nothing.
func (c *Container) zoneMember(zone, name string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		if c.boundary == nil {
			return nil
		}
		if err := testcontainers.WithLabels(map[string]string{zoneLabel: zone, zoneMemberLabel: name})(req); err != nil {
			return err
		}
		return c.zoneHooks()(req)
	}
}

// quorumMember resolves control daemon overrides before enrollment.
func (c *Container) quorumMember(name string) testcontainers.CustomizeRequestOption {
	placement := c.controlPlacement(name)
	if !strings.HasPrefix(name, "mgr.") {
		return placement
	}
	return func(req *testcontainers.GenericContainerRequest) error {
		if err := placement(req); err != nil {
			return err
		}
		return managerPeerHooks(c)(req)
	}
}

func (c *Container) controlPlacement(name string) testcontainers.CustomizeRequestOption {
	z := c.settings.zones
	if mon, ok := strings.CutPrefix(name, "mon."); ok {
		return c.zoneMember(z.monitorZone(mon), name)
	}
	for _, p := range z.managers {
		if name == "mgr."+p.Name {
			return c.zoneMember(p.Zone, name)
		}
	}
	return c.zoneMember(z.quorum, name)
}

// zoneAttachment enrolls a caller's client container on every start, whose
// zone WithZone labels; a start without the label fails. Without zones it
// changes nothing.
func (c *Container) zoneAttachment() testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		if c.boundary == nil {
			return nil
		}
		return c.zoneHooks()(req)
	}
}

// zoneHooks enrolls on start and withdraws before a stop and before the
// removal. A failed withdrawal does not fail the stop: its error is dropped,
// the boundary keeps the member recorded, and the next start or close
// releases the rest.
func (c *Container) zoneHooks() testcontainers.CustomizeRequestOption {
	b := c.boundary
	withdraw := func(ctx context.Context, ctr testcontainers.Container) error {
		b.withdraw(ctx, ctr)
		return nil
	}
	return testcontainers.WithAdditionalLifecycleHooks(testcontainers.ContainerLifecycleHooks{
		PostStarts:    []testcontainers.ContainerHook{b.enroll},
		PreStops:      []testcontainers.ContainerHook{withdraw},
		PreTerminates: []testcontainers.ContainerHook{withdraw},
	})
}

// Zones returns the zone topology of a cluster from WithZoneConfig. It reads
// Ceph's down-reporter settings with the control CLI and inspects the
// cluster's bridges for containers without a zone. Routes come from the
// boundary's cleanup records. To verify forwarding, inspect the member's
// kernel route or send traffic through it. A cluster without zones
// is refused.
//
//purpose:observation,evidence
func (c *Container) Zones(ctx context.Context) (ZoneLayout, error) {
	if c.boundary == nil {
		return ZoneLayout{}, invalidRequest("the cluster has no zones: use WithZoneConfig")
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return ZoneLayout{}, err
	}
	defer c.mu.Unlock()
	var placements []osdZonePlacement
	for _, osd := range c.fleet.osdHandles.each() {
		if !osd.purged {
			placements = append(placements, osdZonePlacement{id: osd.ID, placement: osd.Placement()})
		}
	}
	reporters, err := c.conn().ceph(ctx, "config", "get", "mon", "mon_osd_min_down_reporters")
	if err != nil {
		return ZoneLayout{}, err
	}
	subtree, err := c.conn().ceph(ctx, "config", "get", "mon", "mon_osd_reporter_subtree_level")
	if err != nil {
		return ZoneLayout{}, err
	}
	layout, err := c.boundary.layout(ctx)
	if err != nil {
		return ZoneLayout{}, err
	}
	layout.QuorumZone = c.settings.zones.quorum
	if layout.DownReporters, err = strconv.Atoi(strings.TrimSpace(string(reporters))); err != nil {
		return ZoneLayout{}, fmt.Errorf("parse mon_osd_min_down_reporters %q: %w", reporters, err)
	}
	layout.ReporterSubtree = strings.TrimSpace(string(subtree))
	for i := range layout.Zones {
		layout.Zones[i].ReporterSubtrees = reporterSubtrees(layout.Zones[i].Name, layout.ReporterSubtree, placements)
	}
	return layout, nil
}

type osdZonePlacement struct {
	id        int
	placement OSDConfig
}

// reporterSubtrees counts the distinct buckets of level among the OSDs of
// zone, or zero for a level the fixture does not place.
func reporterSubtrees(zone, level string, osds []osdZonePlacement) int {
	buckets := map[string]bool{}
	for _, osd := range osds {
		if osd.placement.Zone != zone {
			continue
		}
		bucket, ok := crushBucket(level, osd.id, osd.placement)
		if !ok {
			return 0
		}
		buckets[bucket] = true
	}
	delete(buckets, "")
	return len(buckets)
}

// layout returns the zones, members and routes without the Ceph settings.
func (b *zoneBoundary) layout(ctx context.Context) (ZoneLayout, error) {
	if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
		return ZoneLayout{}, err
	}
	defer b.mu.Unlock()
	if b.closed {
		return ZoneLayout{}, errClusterTerminated
	}
	unzoned, err := b.unzonedLocked(ctx)
	if err != nil {
		return ZoneLayout{}, err
	}
	layout := ZoneLayout{Unzoned: unzoned}
	for _, name := range b.settings.names {
		zone := Zone{Name: name}
		if router := b.routers[name]; router != nil {
			zone.Router = ZoneEndpoint{Name: "router." + name, ContainerID: router.ctr.GetContainerID(),
				PublicAddress: router.addrs[PublicNetworkPlane], ClusterAddress: router.addrs[ClusterNetworkPlane]}
		}
		for _, member := range b.enrolled {
			if member.endpoint.zone == name && member.enrolledFor(member.startedAt) {
				zone.Members = append(zone.Members, member.endpoint.view())
			}
		}
		slices.SortFunc(zone.Members, func(a, b ZoneEndpoint) int { return strings.Compare(a.Name, b.Name) })
		layout.Zones = append(layout.Zones, zone)
	}
	slices.SortFunc(layout.Zones, func(a, b Zone) int { return strings.Compare(a.Name, b.Name) })
	for _, member := range b.enrolled {
		for _, dest := range slices.SortedFunc(maps.Keys(member.routes), netip.Addr.Compare) {
			record := member.routes[dest]
			layout.Routes = append(layout.Routes, ZoneRoute{Member: member.endpoint.name, Plane: record.plane, Destination: dest, Via: record.via})
		}
	}
	slices.SortStableFunc(layout.Routes, func(a, b ZoneRoute) int { return strings.Compare(a.Member, b.Member) })
	return layout, nil
}

func (e zoneEndpoint) view() ZoneEndpoint {
	return ZoneEndpoint{Name: e.name, ContainerID: e.id, PublicAddress: e.addrs[PublicNetworkPlane], ClusterAddress: e.addrs[ClusterNetworkPlane]}
}
