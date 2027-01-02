package ceph

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

// zoneFaultTargets takes a Docker-only snapshot under the topology lock. Only
// containers from this cluster's daemon roster can become process targets.
// The caller holds Container.mu.
func (c *Container) zoneFaultTargets(ctx context.Context, zone string, site, mirrorTargets bool) (ZoneLayout, string, []testcontainers.Container, error) {
	if c.closed {
		return ZoneLayout{}, "", nil, errClusterTerminated
	}
	b := c.boundary
	var layout ZoneLayout
	var image string
	if !site {
		if b == nil || !b.settings.declares(zone) {
			return ZoneLayout{}, "", nil, invalidRequest("undeclared zone %q", zone)
		}
		var err error
		layout, err = b.layout(ctx)
		if err != nil {
			return ZoneLayout{}, "", nil, err
		}
		if len(layout.Unzoned) != 0 {
			return ZoneLayout{}, "", nil, invalidRequest("incomplete zone enrollment: %v", layout.Unzoned)
		}
		image = b.settings.helperImage
	}
	roster := map[string]testcontainers.Container{}
	monitors := map[string]bool{}
	add := func(role, _ string, ctr testcontainers.Container) {
		if mirrorTargets && role == "rgw" {
			return
		}
		if ctr != nil {
			id := ctr.GetContainerID()
			roster[id] = ctr
			monitors[id] = role == "mon"
		}
	}
	topology := c.monitorTopology()
	topology.diagnosticDaemons(false, add)
	topology.diagnosticServices(add)
	for _, osd := range c.fleet.osdHandles.each() {
		if !osd.purged {
			add("", "", osd.Container)
		}
	}
	// Mirror clients initiate sessions to native Ceph endpoints. Other
	// mirror clients and gateways are never servers for those sessions.
	if !mirrorTargets {
		r := residents(c)
		if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
			return ZoneLayout{}, "", nil, err
		}
		maps.Copy(roster, r.daemons)
		r.Unlock()
	}
	selected := map[string]bool{}
	for _, z := range layout.Zones {
		if z.Name == zone {
			for _, m := range z.Members {
				selected[m.ContainerID] = true
			}
		}
	}
	var targets []testcontainers.Container
	// Undo runs in reverse. Restore every MON before dynamic addresses.
	ids := slices.Sorted(maps.Keys(roster))
	for _, mon := range []bool{false, true} {
		for _, id := range ids {
			if (site || selected[id]) && monitors[id] == mon {
				targets = append(targets, roster[id])
			}
		}
	}
	return layout, image, targets, nil
}

// reenrollZoneMember repairs the route graph for a restarted daemon without Ceph CLI access.
func (c *Container) reenrollZoneMember(ctx context.Context, ctr testcontainers.Container) error {
	if err := c.boundary.enrollID(ctx, ctr.GetContainerID(), false); err != nil {
		return err
	}
	r := residents(c)
	if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
		return err
	}
	defer r.Unlock()
	for b := range r.peers[ctr.GetContainerID()] {
		if err := b.enrollID(ctx, ctr.GetContainerID(), true); err != nil {
			return err
		}
	}
	return nil
}

// prepareZoneCrash protects outstanding instance faults and captures the
// restart preparation before another endpoint can displace the enrollment.
// The caller holds Container.mu.
func (c *Container) prepareZoneCrash(ctx context.Context, id string) (func(ctx context.Context, verify bool) error, error) {
	name, found, err := c.faults.openInstanceFault(ctx, id)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, invalidRequest("restore the %s before crashing container %s", name, id)
	}
	b := c.boundary
	network := c.staticFacts().NetworkName
	var address netip.Addr
	if b == nil {
		mon := false
		c.monitorTopology().diagnosticDaemons(false, func(role, _ string, ctr testcontainers.Container) {
			if role == "mon" && ctr != nil && ctr.GetContainerID() == id {
				mon = true
			}
		})
		if !mon {
			return nil, nil
		}
	} else {
		if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
			return nil, err
		}
		defer b.mu.Unlock()
		m := b.enrolled[id]
		if m == nil {
			return nil, invalidRequest("lost zone enrollment for %s", id)
		}
		if !strings.HasPrefix(m.endpoint.name, "mon.") {
			return nil, nil
		}
		address = m.endpoint.addrs[PublicNetworkPlane]
	}
	check := func(_ networkLinkClient, running bool, ep *dockernetwork.EndpointSettings) error {
		if !running || ep == nil || !ep.IPAddress.Is4() || address.IsValid() && ep.IPAddress != address {
			return fmt.Errorf("MON no longer running at %s", address)
		}
		return nil
	}
	endpoint, err := monitorEndpoint(ctx, id, network, check)
	if err != nil {
		return nil, err
	}
	address = endpoint.IPAddress
	recorded := dockerbridge.RestoreEndpoint(endpoint)
	var pending bool
	return func(ctx context.Context, verify bool) error {
		if verify {
			// A retry after an uncertain start can find the container already running.
			_, err := monitorEndpoint(ctx, id, network, check)
			return err
		}
		return pinMonitorEndpoint(ctx, id, network, recorded, &pending)
	}, nil
}
