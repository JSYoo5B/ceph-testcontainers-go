package ceph

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/imageexec"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/zoneimage"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
)

// Labels of the zone boundary. zoneLabel and zoneMemberLabel are on every
// zone member: its zone and its name. zoneBoundaryLabel, with the cluster's
// owner ID, is on every router, route agent and on the routers' management
// bridge, so a teardown can show that none is left.
const (
	zoneLabel         = "org.testcontainers.ceph.zone"
	zoneMemberLabel   = "org.testcontainers.ceph.zone.member"
	zoneBoundaryLabel = "org.testcontainers.ceph.zone.boundary"
)

// zoneExecTimeout bounds one command in a router or a route agent.
const zoneExecTimeout = time.Minute

// zoneRouteProtocol is the routing protocol number of every route the
// boundary installs. With the destination, the gateway and the device it
// identifies a route the boundary owns: a route without it is the caller's,
// and the boundary neither replaces nor removes it.
const zoneRouteProtocol = "157"

// zoneBoundary is the routed boundary between the zones of one cluster: a
// management bridge for the routers, one router per zone attached to every
// plane, and for every member one route agent in its network namespace with
// the routes the boundary installed there. It has its own leaf mutex: it is
// taken with or without Container.mu and never takes it. Every container and
// route is recorded before it is created, so close releases what a failed or
// uncertain step left.
type zoneBoundary struct {
	mu       sync.Mutex
	settings zoneSettings
	owner    string
	// planes maps each plane to its bridge: public always, cluster only with a
	// separate replication bridge.
	planes   map[NetworkPlane]string
	docker   *testcontainers.DockerClient
	seed     *testcontainers.DockerNetwork
	routers  map[string]*zoneRouter
	enrolled map[string]*zoneMemberState
	closed   bool
}

// zoneRouter forwards what leaves its zone. addrs and ifaces are its address
// and interface on each plane.
type zoneRouter struct {
	zone   string
	ctr    testcontainers.Container
	addrs  map[NetworkPlane]netip.Addr
	ifaces map[NetworkPlane]string
}

// zoneMemberState is one tracked container: its identity, the start it is
// tracked for, its address and interface on each plane, its route agent and
// the routes installed in its namespace, by destination. A member is tracked
// from its first enrollment step, so close releases a partial enrollment, but
// it is a member of its zone only once complete: after its agent, its own
// routes and the other members' routes to it are all in place.
type zoneMemberState struct {
	clusterOwned      bool // The member carried this cluster's owner label at enrollment.
	endpoint          zoneEndpoint
	startedAt         string
	endpointIDs       map[NetworkPlane]string
	ifaces            map[NetworkPlane]string
	agent             testcontainers.Container
	routes            map[netip.Addr]zoneRouteRecord
	routeCheckPending bool
	complete          bool
}

// enrolledFor reports whether m is a complete enrollment of the start at
// startedAt. A partial enrollment or one of an earlier start is not.
func (m *zoneMemberState) enrolledFor(startedAt string) bool {
	return m != nil && m.complete && m.agent != nil && m.startedAt == startedAt
}

func (m *zoneMemberState) matchesAttachments(info zoneInspection, addrs map[NetworkPlane]netip.Addr) bool {
	return maps.Equal(m.endpoint.addrs, addrs) && maps.Equal(m.endpointIDs, info.endpointIDs)
}

// routable reports whether routes can be installed in m's namespace: it has
// an agent and knows the interface of each of its addresses.
func (m *zoneMemberState) routable() bool {
	if m == nil || m.agent == nil {
		return false
	}
	for plane := range m.endpoint.addrs {
		if m.ifaces[plane] == "" {
			return false
		}
	}
	return true
}

// zoneEndpoint is a container of the planes and its zone.
type zoneEndpoint struct {
	id, name, zone string
	addrs          map[NetworkPlane]netip.Addr
}

// zoneRouteRecord is one route the boundary installed or tried to install:
// through via on plane's device dev, with zoneRouteProtocol.
type zoneRouteRecord struct {
	plane NetworkPlane
	via   netip.Addr
	dev   string
}

// zoneRouteOp installs the route to dest through via on plane in holder's
// namespace or, with remove, removes the boundary's route recorded as via
// and dev.
type zoneRouteOp struct {
	holder string
	plane  NetworkPlane
	dest   netip.Addr
	via    netip.Addr
	dev    string
	remove bool
}

// removal is the operation that removes the route of record to dest in
// holder's namespace.
func (r zoneRouteRecord) removal(holder string, dest netip.Addr) zoneRouteOp {
	return zoneRouteOp{holder: holder, plane: r.plane, dest: dest, via: r.via, dev: r.dev, remove: true}
}

// newZoneBoundary starts the boundary of a cluster whose bridges exist: the
// management bridge and one router per zone. A returned boundary owns what
// was created, also with an error.
func newZoneBoundary(ctx context.Context, settings zoneSettings, owner string, planes map[NetworkPlane]string) (*zoneBoundary, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, fmt.Errorf("zone boundary Docker client: %w", err)
	}
	b := &zoneBoundary{settings: settings, owner: owner, planes: maps.Clone(planes), docker: docker,
		routers: map[string]*zoneRouter{}, enrolled: map[string]*zoneMemberState{}}
	seed, err := network.New(ctx, network.WithLabels(b.labels()), network.WithInternal())
	if seed != nil {
		b.seed = seed
	}
	if err != nil {
		return b, fmt.Errorf("create the zone routers' management bridge: %w", err)
	}
	for _, zone := range settings.names {
		if err := b.addRouter(ctx, zone); err != nil {
			return b, err
		}
	}
	return b, nil
}

func (b *zoneBoundary) labels() map[string]string {
	return map[string]string{zoneBoundaryLabel: b.owner, clusterOwnerLabel: b.owner}
}

func (b *zoneBoundary) sortedPlanes() []NetworkPlane {
	return slices.Sorted(maps.Keys(b.planes))
}

// addRouter starts the router of zone on the management bridge and then
// attaches it to every plane, so that the plane interfaces are created after
// the sysctls and inherit send_redirects 0 from default: a router that
// forwards a packet back out of the interface it came in on must not tell the
// sender to reach the peer directly, which would bypass it.
func (b *zoneBoundary) addRouter(ctx context.Context, zone string) error {
	ctr, err := runContainer(ctx, b.settings.helperImage,
		network.WithNetwork([]string{"zone-" + zone}, b.seed),
		WithIdleEntrypoint(),
		testcontainers.WithLabels(b.labels()),
		testcontainers.WithLabels(map[string]string{zoneLabel: zone}),
		zoneRouterConfinement())
	if ctr == nil {
		return fmt.Errorf("start the router of zone %s: %w", zone, zoneImageStartError(ctx, err))
	}
	router := &zoneRouter{zone: zone, ctr: ctr, addrs: map[NetworkPlane]netip.Addr{}, ifaces: map[NetworkPlane]string{}}
	b.routers[zone] = router
	if err != nil {
		return fmt.Errorf("start the router of zone %s: %w", zone, zoneImageStartError(ctx, err))
	}
	if err := b.checkImage(ctx, ctr, zoneimage.Router); err != nil {
		return fmt.Errorf("router of zone %s: %w", zone, err)
	}
	for _, plane := range b.sortedPlanes() {
		if _, err := b.docker.NetworkConnect(ctx, b.planes[plane], mobycl.NetworkConnectOptions{Container: ctr.GetContainerID()}); err != nil {
			return fmt.Errorf("attach the router of zone %s to the %s plane: %w", zone, plane, err)
		}
	}
	addrs, _, err := b.inspectEndpoint(ctx, ctr.GetContainerID())
	if err != nil {
		return err
	}
	out, err := b.exec(ctx, ctr, "ip", "-o", "-4", "addr", "show")
	if err != nil {
		return fmt.Errorf("router of zone %s: %w", zone, err)
	}
	checks := []string{"/proc/sys/net/ipv4/ip_forward", "/proc/sys/net/ipv4/conf/all/send_redirects"}
	for _, plane := range b.sortedPlanes() {
		addr, found := addrs[plane]
		if !found {
			return fmt.Errorf("the router of zone %s has no IPv4 address on the %s plane", zone, plane)
		}
		iface, err := interfaceWithAddress(out, addr)
		if err != nil {
			return fmt.Errorf("router of zone %s: %w", zone, err)
		}
		router.addrs[plane], router.ifaces[plane] = addr, iface
		checks = append(checks, "/proc/sys/net/ipv4/conf/"+iface+"/send_redirects")
	}
	values, err := b.exec(ctx, ctr, append([]string{"cat"}, checks...)...)
	if err != nil {
		return fmt.Errorf("router of zone %s: %w", zone, err)
	}
	if got := strings.Fields(values); len(got) != len(checks) || got[0] != "1" || slices.ContainsFunc(got[1:], func(v string) bool { return v != "0" }) {
		return fmt.Errorf("the router of zone %s has forwarding sysctls %v = %v, want 1 and then 0", zone, checks, got)
	}
	return nil
}

// zoneRouterConfinement runs a router with no capability and the namespaced
// sysctls of forwarding without redirects. An engine or runtime that refuses
// these sysctls fails the router's start. ceph/preflight starts its router
// probe with it.
func zoneRouterConfinement() testcontainers.CustomizeRequestOption {
	return testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
		host.CapDrop = []string{"ALL"}
		host.Sysctls = map[string]string{
			"net.ipv4.ip_forward":                  "1",
			"net.ipv4.conf.all.send_redirects":     "0",
			"net.ipv4.conf.default.send_redirects": "0",
		}
	})
}

// zoneAgentConfinement runs a route agent as root in networkMode, with
// NET_ADMIN as its only capability. ceph/preflight starts its agent probe
// with it.
func zoneAgentConfinement(networkMode container.NetworkMode) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		for _, option := range []testcontainers.CustomizeRequestOption{
			testcontainers.WithConfigModifier(func(config *container.Config) { config.User = "0:0" }),
			testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
				host.NetworkMode = networkMode
				host.CapDrop = []string{"ALL"}
				host.CapAdd = []string{"NET_ADMIN"}
			}),
		} {
			if err := option(req); err != nil {
				return err
			}
		}
		return nil
	}
}

// inspectEndpoint returns a container's IPv4 address on each plane it is
// attached to, its labels and the time of its current start.
func (b *zoneBoundary) inspectEndpoint(ctx context.Context, id string) (map[NetworkPlane]netip.Addr, zoneInspection, error) {
	inspection, err := b.docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
	if err != nil {
		return nil, zoneInspection{}, fmt.Errorf("inspect zone endpoint %.12s: %w", id, err)
	}
	info := zoneInspection{name: strings.TrimPrefix(inspection.Container.Name, "/"), endpointIDs: make(map[NetworkPlane]string)}
	if inspection.Container.Config != nil {
		info.labels = inspection.Container.Config.Labels
	}
	if state := inspection.Container.State; state != nil {
		info.running, info.startedAt = state.Running, state.StartedAt
		info.stopped = !state.Running && !state.Restarting
	}
	addrs := map[NetworkPlane]netip.Addr{}
	if settings := inspection.Container.NetworkSettings; settings != nil {
		for plane, name := range b.planes {
			if endpoint := settings.Networks[name]; endpoint != nil && endpoint.IPAddress.IsValid() {
				addrs[plane] = endpoint.IPAddress.Unmap()
				info.endpointIDs[plane] = endpoint.EndpointID
			}
		}
	}
	return addrs, info, nil
}

// zoneInspection is what enrollment reads from a container besides its
// addresses.
type zoneInspection struct {
	name, startedAt  string
	running, stopped bool
	labels           map[string]string
	endpointIDs      map[NetworkPlane]string
}

// trackMember records the inspected container's identity before creating its
// route agent. The immutable owner label determines which member namespaces
// can survive the cluster's owner-label sweep.
func (info zoneInspection) trackMember(id, owner string, addrs map[NetworkPlane]netip.Addr) *zoneMemberState {
	name := info.labels[zoneMemberLabel]
	if name == "" {
		name = info.name
	}
	return &zoneMemberState{
		endpoint:     zoneEndpoint{id: id, name: name, zone: info.labels[zoneLabel], addrs: addrs},
		startedAt:    info.startedAt,
		endpointIDs:  info.endpointIDs,
		clusterOwned: owner != "" && info.labels[clusterOwnerLabel] == owner,
		ifaces:       make(map[NetworkPlane]string),
		routes:       make(map[netip.Addr]zoneRouteRecord),
	}
}

// enroll makes a started container a member of the zone its labels name: a
// route agent in its network namespace, a route to every member of another
// zone through its own zone's router, and in every other member a route to
// it through that member's router, or, within the zone, no route. It runs on
// every start, because a start gives the container a new network namespace,
// and does nothing for a complete enrollment of the same start with unchanged
// attachments. A failed step leaves the member tracked but not admitted
// (see unzonedLocked); a retry with the same attachments resumes it.
func (b *zoneBoundary) enroll(ctx context.Context, ctr testcontainers.Container) error {
	return b.enrollID(ctx, ctr.GetContainerID(), false)
}

func (b *zoneBoundary) enrollID(ctx context.Context, id string, peer bool) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return errClusterTerminated
	}
	addrs, info, err := b.inspectEndpoint(ctx, id)
	if err != nil {
		return err
	}
	if peer && info.stopped {
		// ManagerPeer recorded the attachment for both PostStarts and
		// Docker-level crash recovery. No live interface exists to route yet.
		return nil
	}
	if peer {
		info.labels = map[string]string{zoneLabel: b.settings.quorum, zoneMemberLabel: "peer." + info.name, clusterOwnerLabel: info.labels[clusterOwnerLabel]}
	}
	zone := info.labels[zoneLabel]
	if zone == "" {
		return invalidRequest("container %s joins a cluster with zones without a zone: add Container.WithZone", info.name)
	}
	if !b.settings.declares(zone) {
		return invalidRequest("container %s names zone %q, not one of the zones %v", info.name, zone, b.settings.names)
	}
	if len(addrs) == 0 {
		return invalidRequest("zone member %s has no IPv4 address on the cluster's bridges", info.name)
	}
	member := b.enrolled[id]
	switch {
	case member != nil && member.startedAt == info.startedAt && !member.matchesAttachments(info, addrs):
		return invalidRequest("zone member %s changed its network attachments since enrollment: stop and start it to enroll again", member.endpoint.name)
	case member.enrolledFor(info.startedAt):
		return nil
	case member != nil && member.startedAt == info.startedAt:
		// A retry of a partial enrollment of this start: the namespace keeps
		// the agent and the routes already installed, and installing them
		// again is a no-op.
	default:
		if member != nil {
			// The previous start's namespace and its routes are gone.
			if err := b.dropMember(ctx, id); err != nil {
				return err
			}
		}
		if err := b.dropStaleMembers(ctx, id, addrs); err != nil {
			return err
		}
		member = info.trackMember(id, b.owner, addrs)
		b.enrolled[id] = member
	}
	name := member.endpoint.name
	if member.agent == nil {
		agent, err := runContainer(ctx, b.settings.helperImage,
			WithIdleEntrypoint(),
			testcontainers.WithLabels(b.labels()),
			zoneAgentConfinement(container.NetworkMode("container:"+id)))
		if agent != nil {
			member.agent = agent
		}
		if err != nil {
			return fmt.Errorf("start the route agent of %s: %w", name, zoneImageStartError(ctx, err))
		}
	}
	if err := b.checkImage(ctx, member.agent, zoneimage.Agent); err != nil {
		return fmt.Errorf("route agent of %s: %w", name, err)
	}
	out, err := b.exec(ctx, member.agent, "ip", "-o", "-4", "addr", "show")
	if err != nil {
		return fmt.Errorf("route agent of %s: %w", name, err)
	}
	for plane, addr := range addrs {
		iface, err := interfaceWithAddress(out, addr)
		if err != nil {
			return fmt.Errorf("route agent of %s: %w", name, err)
		}
		member.ifaces[plane] = iface
	}
	own, peers, err := planZoneEnrollment(member.endpoint, b.endpointsExcept(id), b.routerAddrs())
	if err != nil {
		return err
	}
	if err := b.applyRoutes(ctx, own); err != nil {
		return err
	}
	if err := b.applyRoutes(ctx, peers); err != nil {
		return err
	}
	member.complete = true
	return nil
}

// endpointsExcept lists the members other than id that can hold routes,
// sorted by name. A partial enrollment without an agent or without the
// interface of every address is left out, so that it does not fail the
// enrollment of another member: its own retry installs the routes between
// them in both directions.
func (b *zoneBoundary) endpointsExcept(id string) []zoneEndpoint {
	var out []zoneEndpoint
	for other, member := range b.enrolled {
		if other != id && member.routable() {
			out = append(out, member.endpoint)
		}
	}
	slices.SortFunc(out, func(a, b zoneEndpoint) int { return strings.Compare(a.name, b.name) })
	return out
}

func (b *zoneBoundary) routerAddrs() map[string]map[NetworkPlane]netip.Addr {
	out := map[string]map[NetworkPlane]netip.Addr{}
	for zone, router := range b.routers {
		out[zone] = maps.Clone(router.addrs)
	}
	return out
}

// dropStaleMembers removes the records of members that share an address with
// a joining container: Docker gives a stopped or removed container's address
// to the next one, so such a member no longer has it.
func (b *zoneBoundary) dropStaleMembers(ctx context.Context, joining string, addrs map[NetworkPlane]netip.Addr) error {
	for _, id := range slices.Sorted(maps.Keys(b.enrolled)) {
		if id == joining {
			continue
		}
		member := b.enrolled[id]
		shares := false
		for _, addr := range member.endpoint.addrs {
			shares = shares || slices.Contains(slices.Collect(maps.Values(addrs)), addr)
		}
		if !shares {
			continue
		}
		_, info, err := b.inspectEndpoint(ctx, id)
		if !onlyMissingHostResource(err) {
			return err
		}
		if err == nil && info.running && info.startedAt == member.startedAt {
			return fmt.Errorf("zone member %s is still running with an enrollment for an address of the joining container", member.endpoint.name)
		}
		if err := b.dropMember(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// recoverEndpoint retires the entire set of vanished namespaces before
// planning routes for the first restart. A stopped member's route agent
// can still run after Docker has removed all its interfaces. Only surviving
// namespaces need withdrawals. Retain each failed withdrawal for retry.
func (b *zoneBoundary) recoverEndpoint(ctx context.Context, id string, peer bool) error {
	if b == nil {
		return nil
	}
	if err := b.retireNamespaces(ctx); err != nil {
		return err
	}
	return b.enrollID(ctx, id, peer)
}

func (b *zoneBoundary) retireNamespaces(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return errClusterTerminated
	}
	var stale []string
	for id, m := range b.enrolled {
		_, info, err := b.inspectEndpoint(ctx, id)
		if !onlyMissingHostResource(err) {
			return err
		}
		if err != nil || !info.running || info.startedAt != m.startedAt {
			stale = append(stale, id)
		}
	}
	for _, id := range stale {
		m := b.enrolled[id]
		m.complete = false
		clear(m.routes)
		clear(m.ifaces)
	}
	slices.Sort(stale)
	for _, id := range stale {
		if err := b.dropMember(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// dropMember forgets a member whose namespace is gone: it removes its agent
// and the other members' routes to its addresses.
func (b *zoneBoundary) dropMember(ctx context.Context, id string) error {
	member := b.enrolled[id]
	if member == nil {
		return nil
	}
	var ops []zoneRouteOp
	for other, peer := range b.enrolled {
		if other == id {
			continue
		}
		for _, addr := range member.endpoint.addrs {
			if record, found := peer.routes[addr]; found {
				ops = append(ops, record.removal(other, addr))
			}
		}
	}
	err := b.applyRoutes(ctx, ops)
	if member.agent != nil {
		err = errors.Join(err, releaseZoneAgent(ctx, member))
	}
	if err != nil {
		return err
	}
	delete(b.enrolled, id)
	return nil
}

// withdraw removes a member that is about to stop or be removed: the other
// members' routes to it and its agent. A member whose withdrawal fails stays
// recorded, and close releases what is left: its agent and the routes of the
// live members.
func (b *zoneBoundary) withdraw(ctx context.Context, ctr testcontainers.Container) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		_ = b.dropMember(ctx, ctr.GetContainerID())
	}
}

// applyRoutes runs ops, grouped by holder in one command each. A route is
// recorded before it is installed, so close removes a failed or uncertain
// installation, and forgotten only after its removal succeeded. Neither
// touches a route the boundary does not own (see zoneRouteCommand).
func (b *zoneBoundary) applyRoutes(ctx context.Context, ops []zoneRouteOp) error {
	byHolder := map[string][]zoneRouteOp{}
	for _, op := range ops {
		byHolder[op.holder] = append(byHolder[op.holder], op)
	}
	var errs []error
	for _, holder := range slices.Sorted(maps.Keys(byHolder)) {
		member := b.enrolled[holder]
		if member == nil || member.agent == nil {
			errs = append(errs, fmt.Errorf("zone member %.12s has no route agent", holder))
			continue
		}
		var script []string
		for _, op := range byHolder[holder] {
			if !op.remove {
				op.dev = member.ifaces[op.plane]
				member.routeCheckPending = true
				member.routes[op.dest] = zoneRouteRecord{plane: op.plane, via: op.via, dev: op.dev}
			}
			script = append(script, zoneRouteCommand(op))
		}
		if _, err := b.exec(ctx, member.agent, "sh", "-ec", strings.Join(script, "\n")); err != nil {
			errs = append(errs, fmt.Errorf("routes of %s: %w", member.endpoint.name, err))
			continue
		}
		for _, op := range byHolder[holder] {
			if op.remove {
				delete(member.routes, op.dest)
			}
		}
	}
	return errors.Join(errs...)
}

// zoneRouteCommand is the shell command of op. An installation adds the
// route with zoneRouteProtocol when no route to the destination is in the
// main table, succeeds when the only one is the boundary's own, as on a retry,
// and fails when any other is there: the boundary neither replaces nor
// shadows a caller's route. A removal deletes only a route that still matches
// the boundary's record, destination, gateway, device and protocol, and
// succeeds when none is left; a route that someone replaced or removed is no
// longer the boundary's and stays.
func zoneRouteCommand(op zoneRouteOp) string {
	dest := op.dest.String() + "/32"
	owned := dest + " via " + op.via.String() + " dev " + op.dev + " proto " + zoneRouteProtocol
	if op.remove {
		return "ip route del " + owned + " 2>/dev/null || true; routes=$(ip -o -4 route show exact " + owned + ") || exit $?; test -z \"$routes\""
	}
	// A filtered ip route show can omit fields from its output (for example,
	// proto). Compare counts after both lookups have succeeded.
	return "routes=$(ip -o -4 route show exact " + dest + ") || exit $?; own=$(ip -o -4 route show exact " + owned + ") || exit $?; " +
		"if [ -z \"$routes\" ]; then ip route add " + owned + "; " +
		"elif [ -z \"$own\" ] || [ \"$(printf '%s\\n' \"$routes\" | wc -l)\" -ne \"$(printf '%s\\n' \"$own\" | wc -l)\" ]; then " +
		"echo \"a route to " + dest + " that the zone boundary does not own is in place: $routes\" >&2; exit 1; fi"
}

// planZoneEnrollment returns the routes that enrolling joining needs: in its
// own namespace one per address of every member of another zone on a plane
// both share, through its zone's router, and in every member of another zone
// one to each of joining's shared addresses, through that member's router.
// Members of the same zone reach each other on the bridge and get no route.
// It refuses a zone without a
// router, a router without an address on a plane it serves and an address
// that two members or a member and a router share.
func planZoneEnrollment(joining zoneEndpoint, members []zoneEndpoint, routers map[string]map[NetworkPlane]netip.Addr) (own, peers []zoneRouteOp, err error) {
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
	for _, zone := range slices.Sorted(maps.Keys(routers)) {
		for _, plane := range slices.Sorted(maps.Keys(routers[zone])) {
			if err := claim("the router of zone "+zone, routers[zone][plane]); err != nil {
				return nil, nil, err
			}
		}
	}
	for _, ep := range append([]zoneEndpoint{joining}, members...) {
		if _, found := routers[ep.zone]; !found {
			return nil, nil, fmt.Errorf("zone %s of %s has no router", ep.zone, ep.name)
		}
		for _, plane := range slices.Sorted(maps.Keys(ep.addrs)) {
			if err := claim(ep.name, ep.addrs[plane]); err != nil {
				return nil, nil, err
			}
		}
	}
	via := func(zone string, plane NetworkPlane, holder string) (netip.Addr, error) {
		addr, found := routers[zone][plane]
		if !found {
			return netip.Addr{}, fmt.Errorf("the router of zone %s has no %s address for %s", zone, plane, holder)
		}
		return addr, nil
	}
	for _, peer := range members {
		for _, plane := range slices.Sorted(maps.Keys(joining.addrs)) {
			dest, shared := peer.addrs[plane]
			if !shared {
				continue
			}
			if peer.zone == joining.zone {
				continue
			}
			ownVia, err := via(joining.zone, plane, joining.name)
			if err != nil {
				return nil, nil, err
			}
			peerVia, err := via(peer.zone, plane, peer.name)
			if err != nil {
				return nil, nil, err
			}
			own = append(own, zoneRouteOp{holder: joining.id, plane: plane, dest: dest, via: ownVia})
			peers = append(peers, zoneRouteOp{holder: peer.id, plane: plane, dest: joining.addrs[plane], via: peerVia})
		}
	}
	return own, peers, nil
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

func (b *zoneBoundary) exec(ctx context.Context, ctr testcontainers.Container, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, zoneExecTimeout)
	defer cancel()
	out, err := commandOnce(ctx, ctr, args...)
	return strings.TrimSpace(string(out)), err
}

// zoneImageStartError classifies only an explicit missing executable.
func zoneImageStartError(ctx context.Context, err error) error {
	if ctx.Err() == nil && imageexec.MissingExecutable(err) {
		return classify(ErrImageCapability, zoneimage.ErrCapability)
	}
	return err
}

// checkImage uses the preflight's exact lookup and classification before the
// boundary mutates plane attachments or routes. The caller already owns ctr.
func (b *zoneBoundary) checkImage(ctx context.Context, ctr testcontainers.Container, role zoneimage.Role) error {
	out, err := b.exec(ctx, ctr, zoneimage.Argv(role)...)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if errors.Is(err, ErrImageCapability) || imageexec.MissingExecutable(err) || imageexec.ContainerFailure(ctx, ctr) {
			return classify(ErrImageCapability, zoneimage.ErrCapability)
		}
		var native *NativeFailure
		if !errors.As(err, &native) {
			return err
		}
		checked := zoneimage.Check(role, native.ExitCode, []byte(out))
		if errors.Is(checked, zoneimage.ErrCapability) {
			return classify(ErrImageCapability, checked)
		}
		return err
	}
	checked := zoneimage.Check(role, 0, []byte(out))
	if errors.Is(checked, zoneimage.ErrCapability) {
		return classify(ErrImageCapability, checked)
	}
	if checked != nil {
		return classify(ErrNativeFailure, checked)
	}
	return nil
}

// router returns the router of zone after checking that every container on
// every configured plane's bridge is a router or a member completely enrolled
// for its current start and attachments: any other container could
// reach the other zones directly.
func (b *zoneBoundary) router(ctx context.Context, zone string, plane NetworkPlane) (testcontainers.Container, string, error) {
	if b == nil {
		return nil, "", invalidRequest("the cluster has no zones: use WithZoneConfig")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, "", errClusterTerminated
	}
	router := b.routers[zone]
	if router == nil {
		return nil, "", invalidRequest("zone %q is not one of the zones %v", zone, b.settings.names)
	}
	name, found := b.planes[plane]
	if !found && plane == ClusterNetworkPlane {
		// With one bridge the cluster plane is the public one.
		name, found = b.planes[PublicNetworkPlane]
	}
	if !found {
		return nil, "", invalidRequest("invalid Ceph network plane %q", plane)
	}
	unzoned, err := b.unzonedLocked(ctx)
	if err != nil {
		return nil, "", err
	}
	if len(unzoned) > 0 {
		return nil, "", invalidRequest("containers %v are on the cluster's bridges without a zone and would bypass the boundary", unzoned)
	}
	return router.ctr, name, nil
}

// unzonedLocked lists the containers on the planes' bridges that are neither
// a router nor a member completely enrolled for its current start: a partial
// enrollment, whose missing routes would let it reach another zone directly,
// is listed. The caller holds mu.
func (b *zoneBoundary) unzonedLocked(ctx context.Context) ([]string, error) {
	known := map[string]bool{}
	for _, router := range b.routers {
		known[router.ctr.GetContainerID()] = true
	}
	var unzoned []string
	for _, plane := range b.sortedPlanes() {
		inspection, err := b.docker.NetworkInspect(ctx, b.planes[plane], mobycl.NetworkInspectOptions{})
		if err != nil {
			return nil, fmt.Errorf("inspect the %s plane: %w", plane, err)
		}
		for id, resource := range inspection.Network.Containers {
			if known[id] {
				continue
			}
			admitted, err := b.admittedLocked(ctx, id)
			if err != nil {
				return nil, err
			}
			if admitted {
				known[id] = true
				continue
			}
			unzoned = append(unzoned, fmt.Sprintf("%s (%s plane)", resource.Name, plane))
		}
	}
	slices.Sort(unzoned)
	return slices.Compact(unzoned), nil
}

// admittedLocked reports whether the container id on a plane's bridge is a
// member completely enrolled for its current start and attachments. A container the boundary
// never tracked, such as one attached to the bridge without
// Container.WithZone, is not, and neither is a partial enrollment; only a
// complete one is inspected for a restart or attachment change.
// The caller holds mu.
func (b *zoneBoundary) admittedLocked(ctx context.Context, id string) (bool, error) {
	member := b.enrolled[id]
	if member == nil || !member.enrolledFor(member.startedAt) {
		return false, nil
	}
	addrs, info, err := b.inspectEndpoint(ctx, id)
	if err != nil {
		return false, err
	}
	return info.running && member.enrolledFor(info.startedAt) && member.matchesAttachments(info, addrs), nil
}

// close releases the boundary before the cluster's containers are removed:
// each member's routes and agent, then the routers and the management bridge,
// and then checks that no container or network with the boundary's label is
// left before it closes its Docker client. A route of the caller stays.
// Network shaping on the routers is restored before, by the fault registry. A
// failed step keeps what it could not release for a retried Terminate. The
// returned IDs exempt those agents from the owner-label sweep.
func (b *zoneBoundary) close(ctx context.Context) ([]error, map[string]bool) {
	if b == nil {
		return nil, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	if b.docker == nil {
		return nil, nil // Released by an earlier Terminate.
	}
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(b.enrolled)) {
		if err := b.releaseMemberLocked(ctx, id); err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, b.releaseRoutersLocked(ctx)...)
	if len(errs) > 0 {
		return errs, b.retainedAgentsLocked()
	}
	if err := b.checkReleasedLocked(ctx); err != nil {
		return []error{err}, nil
	}
	if err := b.closeClientLocked(); err != nil {
		return []error{err}, nil
	}
	return nil, nil
}

// releaseMemberLocked drains the namespace of the member id and then removes
// its agent and its enrollment. A member whose inspection fails keeps its
// routes and agent. A member that is gone or restarted has lost its namespace
// and the routes in it; a live one must confirm that no route of the boundary
// is left before its agent goes. Unlike dropMember it leaves the other
// members' routes to it, which their own release drains. The caller holds mu.
func (b *zoneBoundary) releaseMemberLocked(ctx context.Context, id string) error {
	member := b.enrolled[id]
	if member.agent == nil {
		delete(b.enrolled, id)
		return nil
	}
	_, info, inspectErr := b.inspectEndpoint(ctx, id)
	if !onlyMissingHostResource(inspectErr) {
		return inspectErr
	}
	if inspectErr == nil && info.running && info.startedAt == member.startedAt {
		if err := b.drainMemberRoutesLocked(ctx, id, member); err != nil {
			return err
		}
	}
	if err := releaseZoneAgent(ctx, member); err != nil {
		return err
	}
	delete(b.enrolled, id)
	return nil
}

// drainMemberRoutesLocked removes the routes the boundary recorded in the live
// namespace of member and reads back that none with zoneRouteProtocol is
// left. routeCheckPending stays set until that readback succeeds, also when
// no route is recorded any more, so a retry checks again. The caller holds mu.
func (b *zoneBoundary) drainMemberRoutesLocked(ctx context.Context, id string, member *zoneMemberState) error {
	if len(member.routes) == 0 && !member.routeCheckPending {
		return nil
	}
	member.routeCheckPending = true
	var ops []zoneRouteOp
	for dest, record := range member.routes {
		ops = append(ops, record.removal(id, dest))
	}
	slices.SortFunc(ops, func(a, b zoneRouteOp) int { return a.dest.Compare(b.dest) })
	if err := b.applyRoutes(ctx, ops); err != nil {
		return err
	}
	left, err := b.exec(ctx, member.agent, "ip", "-o", "-4", "route", "show", "proto", zoneRouteProtocol)
	if err != nil {
		return fmt.Errorf("routes of %s: %w", member.endpoint.name, err)
	}
	if left != "" {
		return fmt.Errorf("%s keeps routes of the zone boundary: %s", member.endpoint.name, left)
	}
	member.routeCheckPending = false
	return nil
}

// releaseZoneAgent removes the route agent of member and forgets it once it is
// gone. An agent whose removal failed stays recorded for a retry.
func releaseZoneAgent(ctx context.Context, member *zoneMemberState) error {
	if err := member.agent.Terminate(ctx, testcontainers.StopTimeout(0)); !onlyMissingHostResource(err) {
		return fmt.Errorf("remove the route agent of %s: %w", member.endpoint.name, err)
	}
	member.agent = nil
	return nil
}

// releaseRoutersLocked removes every router it can and then, once no router
// is left, their management bridge. A router or bridge that could not be
// removed stays recorded for a retry. The caller holds mu.
func (b *zoneBoundary) releaseRoutersLocked(ctx context.Context) []error {
	var errs []error
	for _, zone := range slices.Sorted(maps.Keys(b.routers)) {
		if err := b.routers[zone].ctr.Terminate(ctx, testcontainers.StopTimeout(0)); !onlyMissingHostResource(err) {
			errs = append(errs, fmt.Errorf("remove the router of zone %s: %w", zone, err))
			continue
		}
		delete(b.routers, zone)
	}
	if b.seed != nil && len(b.routers) == 0 {
		if err := b.seed.Remove(ctx); !onlyMissingHostResource(err) {
			errs = append(errs, fmt.Errorf("remove the zone routers' management bridge: %w", err))
		} else {
			b.seed = nil
		}
	}
	return errs
}

// retainedAgentsLocked returns the IDs of the agents still recorded for
// members the cluster does not own. A caller-owned namespace can outlive the
// cluster, so the owner-label sweep keeps its agent available to finish route
// cleanup on the next Terminate. The caller holds mu.
func (b *zoneBoundary) retainedAgentsLocked() map[string]bool {
	retained := make(map[string]bool, len(b.enrolled))
	for _, member := range b.enrolled {
		if !member.clusterOwned && member.agent != nil {
			retained[member.agent.GetContainerID()] = true
		}
	}
	return retained
}

// closeClientLocked closes the boundary's Docker client after the final
// inventory found everything released; a later close then has nothing to do.
// The caller holds mu.
func (b *zoneBoundary) closeClientLocked() error {
	if err := b.docker.Close(); err != nil {
		return fmt.Errorf("close the zone boundary's Docker client: %w", err)
	}
	b.docker = nil
	return nil
}

// checkReleasedLocked fails when a container or a network with the
// boundary's label is left. The caller holds mu.
func (b *zoneBoundary) checkReleasedLocked(ctx context.Context) error {
	filter := mobycl.Filters{}.Add("label", zoneBoundaryLabel+"="+b.owner)
	ctrs, err := b.docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: filter})
	if err != nil {
		return fmt.Errorf("list the zone boundary's containers: %w", err)
	}
	nets, err := b.docker.NetworkList(ctx, mobycl.NetworkListOptions{Filters: filter})
	if err != nil {
		return fmt.Errorf("list the zone boundary's networks: %w", err)
	}
	if len(ctrs.Items) > 0 || len(nets.Items) > 0 {
		return fmt.Errorf("the zone boundary left %d containers and %d networks", len(ctrs.Items), len(nets.Items))
	}
	return nil
}
