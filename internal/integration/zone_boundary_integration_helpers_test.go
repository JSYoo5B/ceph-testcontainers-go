//go:build all || integration

package integration_test

import (
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"strings"

	cerrdefs "github.com/containerd/errdefs"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// A logical availability zone on one Docker engine is a set of endpoints of
// the cluster's own bridges. The fixture keeps one public and one cluster
// bridge, so endpoints of two zones share each plane's subnet. The boundary
// between them is a pair of run-owned routers per cluster, one for the traffic
// that leaves each zone, attached to every plane, and one /32 route per
// cross-zone peer address in every endpoint's network namespace. The helpers
// below decide the routes and judge the observations; the Docker operations
// are in the zone boundary batch's own files.

const (
	zonePublicPlane  = "public"
	zoneClusterPlane = "cluster"
)

// zoneEndpoint is one container of the cluster's bridges and its zone. Addrs
// holds its IPv4 address on each plane it is attached to.
type zoneEndpoint struct {
	Name, Zone, ContainerID string
	Addrs                   map[string]netip.Addr
}

// zoneRouterAddrs is the router that carries what leaves its zone: its name and
// its address on each plane.
type zoneRouterAddrs struct {
	Name  string
	Addrs map[string]netip.Addr
}

// zoneRoute sends what Endpoint sends to Dest on Plane through Via, the
// address of Router on that plane.
type zoneRoute struct {
	Endpoint, Plane, Router string
	Dest, Via               netip.Addr
}

func (r zoneRoute) String() string {
	return fmt.Sprintf("%s: %s/32 via %s (%s, %s plane)", r.Endpoint, r.Dest, r.Via, r.Router, r.Plane)
}

// planZoneRoutes returns, for every endpoint, one route per address of every
// endpoint of another zone on a plane that both share, through the router
// that egress names for the endpoint's own zone. Every forwarded packet then
// crosses exactly one router: the one of the zone it leaves. It refuses an
// endpoint without a router for its zone, a router without an address on a
// plane it must serve, an invalid or non-IPv4 address, and any address that
// two endpoints or routers share, because a duplicate would make a route
// ambiguous or point it at a router.
func planZoneRoutes(endpoints []zoneEndpoint, egress map[string]zoneRouterAddrs) ([]zoneRoute, error) {
	owner := map[netip.Addr]string{}
	claim := func(who string, addr netip.Addr) error {
		if !addr.IsValid() || !addr.Is4() {
			return fmt.Errorf("%s has no IPv4 address (%v)", who, addr)
		}
		if other, found := owner[addr]; found {
			return fmt.Errorf("%s and %s share %s", other, who, addr)
		}
		owner[addr] = who
		return nil
	}
	names := map[string]bool{}
	zones := map[string]bool{}
	for _, ep := range endpoints {
		if ep.Name == "" || ep.Zone == "" {
			return nil, fmt.Errorf("endpoint %+v lacks a name or zone", ep)
		}
		if names[ep.Name] {
			return nil, fmt.Errorf("endpoint %s is listed twice", ep.Name)
		}
		names[ep.Name] = true
		zones[ep.Zone] = true
		if _, found := egress[ep.Zone]; !found {
			return nil, fmt.Errorf("zone %s of %s has no egress router", ep.Zone, ep.Name)
		}
		for _, plane := range zoneSortedPlanes(ep.Addrs) {
			if err := claim(ep.Name+" "+plane, ep.Addrs[plane]); err != nil {
				return nil, err
			}
		}
	}
	if len(zones) < 2 {
		return nil, fmt.Errorf("%d zone(s) have no boundary", len(zones))
	}
	for _, zone := range zoneSortedKeys(egress) {
		router := egress[zone]
		for _, plane := range zoneSortedPlanes(router.Addrs) {
			if err := claim("router "+router.Name+" "+plane, router.Addrs[plane]); err != nil {
				return nil, err
			}
		}
	}
	var routes []zoneRoute
	for _, ep := range endpoints {
		router := egress[ep.Zone]
		for _, peer := range endpoints {
			if peer.Zone == ep.Zone {
				continue
			}
			for _, plane := range zoneSortedPlanes(ep.Addrs) {
				dest, shared := peer.Addrs[plane]
				if !shared {
					continue
				}
				via, served := router.Addrs[plane]
				if !served {
					return nil, fmt.Errorf("router %s has no %s address for %s to %s", router.Name, plane, ep.Name, peer.Name)
				}
				routes = append(routes, zoneRoute{Endpoint: ep.Name, Plane: plane, Router: router.Name, Dest: dest, Via: via})
			}
		}
	}
	return routes, nil
}

func zoneSortedPlanes(addrs map[string]netip.Addr) []string {
	return zoneSortedKeys(addrs)
}

func zoneSortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// checkRouteLookup compares a lookup with the expected path: through via, or
// on-link when via is invalid, on dev and from src.
func checkRouteLookup(got harness.ZoneLookup, dest, via, src netip.Addr, dev string) error {
	switch {
	case got.Dest != dest:
		return fmt.Errorf("lookup is for %s, not %s", got.Dest, dest)
	case got.Via != via:
		if !via.IsValid() {
			return fmt.Errorf("%s goes through %s, not directly", dest, got.Via)
		}
		return fmt.Errorf("%s goes through %v, not %s", dest, got.Via, via)
	case got.Dev != dev:
		return fmt.Errorf("%s leaves through %s, not %s", dest, got.Dev, dev)
	case got.Src != src:
		return fmt.Errorf("%s is sent from %s, not %s", dest, got.Src, src)
	}
	return nil
}

// routesThrough returns the lines of `ip -o -4 route show` whose gateway is
// one of vias: the routes a boundary left behind.
func routesThrough(out string, vias []netip.Addr) []string {
	var left []string
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		for i := 0; i+1 < len(fields); i++ {
			if fields[i] != "via" {
				continue
			}
			if addr, err := netip.ParseAddr(fields[i+1]); err == nil && slices.Contains(vias, addr) {
				left = append(left, strings.TrimSpace(line))
			}
		}
	}
	return left
}

// interfaceWithAddress returns the interface that `ip -o -4 addr show` lists
// with addr.
func interfaceWithAddress(out string, addr netip.Addr) (string, error) {
	var found []string
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		for i := 0; i+1 < len(fields); i++ {
			if fields[i] != "inet" {
				continue
			}
			prefix, err := netip.ParsePrefix(fields[i+1])
			if err == nil && prefix.Addr() == addr && len(fields) > 1 {
				name, _, _ := strings.Cut(fields[1], "@")
				found = append(found, name)
			}
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		return "", fmt.Errorf("no interface has %s", addr)
	default:
		return "", fmt.Errorf("interfaces %v all have %s", found, addr)
	}
}

type zoneRTT = harness.ZoneRTT

// actingZones groups an acting set by the zone of each OSD. An OSD whose zone
// is unknown is an error, because the expectation would not be interpretable.
func actingZones(acting []int, zoneOf map[int]string) (map[string][]int, error) {
	zones := map[string][]int{}
	for _, id := range acting {
		zone, found := zoneOf[id]
		if !found {
			return nil, fmt.Errorf("osd.%d of acting set %v has no zone", id, acting)
		}
		zones[zone] = append(zones[zone], id)
	}
	return zones, nil
}

// classifyTwoSubnetPath names what a routed probe across two Docker bridges
// observed. A run with no successful connection and only timeouts is
// loss-compatible; other connect failures retain their distinct outcome.
func classifyTwoSubnetPath(r zoneRTT) string {
	switch {
	case r.Requested == 0:
		return "not executed"
	case r.OK == r.Requested:
		return "forwarded"
	case harness.CheckZoneCut(r, netip.Addr{}) == nil:
		return "timed out"
	case r.OK == 0:
		return "connect failed"
	default:
		return "partly forwarded"
	}
}

// zoneGatewayModeUnavailable reports whether err is the engine refusing a
// bridge gateway mode it does not know. The bridge driver rejects such a mode
// as an invalid parameter whose message ends with "(unknown gateway mode
// <mode>)". Every other failure to create a bridge, such as an exhausted
// address pool or an API timeout, is a setup error and not an observation
// about the mode.
func zoneGatewayModeUnavailable(mode string, err error) bool {
	return err != nil && mode != "" && cerrdefs.IsInvalidArgument(err) &&
		strings.Contains(err.Error(), "(unknown gateway mode "+mode+")")
}

// zoneTwoSubnetOutcome is the record of one zone bridge gateway mode in the
// two-subnet probe. Unavailable holds the engine's refusal of the mode, and
// then no probe ran. Otherwise both routed probes ran and their results are
// the observation.
type zoneTwoSubnetOutcome struct {
	Mode                           string
	Unavailable                    error
	ZoneAddressed, SharedAddressed zoneRTT
}

func (o zoneTwoSubnetOutcome) String() string {
	if o.Unavailable != nil {
		return fmt.Sprintf("gateway mode %s: unavailable, the engine refused the mode (%v); zone-addressed and shared-addressed probes not executed", o.Mode, o.Unavailable)
	}
	return fmt.Sprintf("gateway mode %s: probes executed; zone-addressed through the router %s (%s); shared-addressed through the router %s (%s)",
		o.Mode, classifyTwoSubnetPath(o.ZoneAddressed), o.ZoneAddressed, classifyTwoSubnetPath(o.SharedAddressed), o.SharedAddressed)
}
