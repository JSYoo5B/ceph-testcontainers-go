package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/zoneimage"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func zoneAddrs(public, cluster string) map[NetworkPlane]netip.Addr {
	addrs := map[NetworkPlane]netip.Addr{PublicNetworkPlane: netip.MustParseAddr(public)}
	if cluster != "" {
		addrs[ClusterNetworkPlane] = netip.MustParseAddr(cluster)
	}
	return addrs
}

func zoneRouters() map[string]map[NetworkPlane]netip.Addr {
	return map[string]map[NetworkPlane]netip.Addr{
		"a": zoneAddrs("10.0.0.250", "10.1.0.250"),
		"b": zoneAddrs("10.0.0.251", "10.1.0.251"),
	}
}

func TestPlanZoneEnrollmentRoutesEveryCrossZonePacketThroughOneRouter(t *testing.T) {
	members := []zoneEndpoint{
		{id: "mon", name: "mon.a", zone: "a", addrs: zoneAddrs("10.0.0.2", "")},
		{id: "osd0", name: "osd.0", zone: "a", addrs: zoneAddrs("10.0.0.3", "10.1.0.3")},
		{id: "osd1", name: "osd.1", zone: "b", addrs: zoneAddrs("10.0.0.4", "10.1.0.4")},
	}
	joining := zoneEndpoint{id: "osd2", name: "osd.2", zone: "b", addrs: zoneAddrs("10.0.0.5", "10.1.0.5")}
	own, peers, err := planZoneEnrollment(joining, members, zoneRouters())
	if err != nil {
		t.Fatal(err)
	}
	got := func(ops []zoneRouteOp) []string {
		var out []string
		for _, op := range ops {
			if op.remove {
				t.Fatalf("enrollment planned a removal %+v", op)
			}
			out = append(out, op.holder+" "+string(op.plane)+" "+op.dest.String()+" via "+op.via.String())
		}
		return out
	}
	// The joining OSD reaches zone a through its own zone's router, on each
	// plane it shares with the peer; the MON has no cluster address.
	wantOwn := []string{
		"osd2 public 10.0.0.2 via 10.0.0.251",
		"osd2 cluster 10.1.0.3 via 10.1.0.251",
		"osd2 public 10.0.0.3 via 10.0.0.251",
	}
	if g := got(own); !slices.Equal(g, wantOwn) {
		t.Fatalf("own routes %v, want %v", g, wantOwn)
	}
	// Zone a reaches it through zone a's router. The same-zone peer gets
	// nothing, not even a removal: a route it has to the joining address is
	// not the boundary's.
	wantPeers := []string{
		"mon public 10.0.0.5 via 10.0.0.250",
		"osd0 cluster 10.1.0.5 via 10.1.0.250",
		"osd0 public 10.0.0.5 via 10.0.0.250",
	}
	if g := got(peers); !slices.Equal(g, wantPeers) {
		t.Fatalf("peer routes %v, want %v", g, wantPeers)
	}
}

func TestPlanZoneEnrollmentRefusesAmbiguousAddresses(t *testing.T) {
	routers := zoneRouters()
	member := zoneEndpoint{id: "x", name: "x", zone: "a", addrs: zoneAddrs("10.0.0.2", "")}
	for name, tc := range map[string]struct {
		joining zoneEndpoint
		routers map[string]map[NetworkPlane]netip.Addr
	}{
		"shared address":       {zoneEndpoint{id: "y", name: "y", zone: "b", addrs: zoneAddrs("10.0.0.2", "")}, routers},
		"router address":       {zoneEndpoint{id: "y", name: "y", zone: "b", addrs: zoneAddrs("10.0.0.250", "")}, routers},
		"zone without router":  {zoneEndpoint{id: "y", name: "y", zone: "c", addrs: zoneAddrs("10.0.0.3", "")}, routers},
		"router without plane": {zoneEndpoint{id: "y", name: "y", zone: "b", addrs: zoneAddrs("10.0.0.3", "")}, map[string]map[NetworkPlane]netip.Addr{"a": zoneAddrs("10.0.0.250", ""), "b": {}}},
		"IPv6 address":         {zoneEndpoint{id: "y", name: "y", zone: "b", addrs: map[NetworkPlane]netip.Addr{PublicNetworkPlane: netip.MustParseAddr("fd00::3")}}, routers},
	} {
		if _, _, err := planZoneEnrollment(tc.joining, []zoneEndpoint{member}, tc.routers); err == nil {
			t.Errorf("%s: planned without an error", name)
		}
	}
}

// TestZoneRouteCommands pins the ownership rules of the route commands: an
// installation adds with the boundary's protocol and refuses any other route
// to the destination instead of replacing it; a removal deletes only the
// recorded gateway, device and protocol. The kernel's matching of these
// selectors is exercised natively by TestRegionalZoneTopology.
func TestZoneRouteCommands(t *testing.T) {
	record := zoneRouteRecord{plane: PublicNetworkPlane, via: netip.MustParseAddr("10.0.0.250"), dev: "eth0"}
	dest := netip.MustParseAddr("10.0.0.5")
	owned := "10.0.0.5/32 via 10.0.0.250 dev eth0 proto 157"
	install := zoneRouteCommand(zoneRouteOp{dest: dest, via: record.via, dev: record.dev})
	for _, want := range []string{
		"routes=$(ip -o -4 route show exact 10.0.0.5/32) || exit $?",
		"own=$(ip -o -4 route show exact " + owned + ") || exit $?",
		"then ip route add " + owned + ";",
		"exit 1; fi",
	} {
		if !strings.Contains(install, want) {
			t.Errorf("install %q lacks %q", install, want)
		}
	}
	if strings.Contains(install, "replace") {
		t.Errorf("install %q replaces a route it does not own", install)
	}
	for _, lookup := range []string{"destination", "owned"} {
		t.Run("install stops on failed "+lookup+" lookup", func(t *testing.T) {
			const fakeIP = `ip() {
				if [ "$1" = route ]; then echo "unexpected route mutation"; return 0; fi
				if [ "$#" = 6 ]; then
					[ "$failed_lookup" != destination ]
				else
					[ "$failed_lookup" != owned ]
				fi
			}
`
			cmd := exec.CommandContext(t.Context(), "sh", "-ec", fakeIP+install)
			cmd.Env = append(cmd.Environ(), "failed_lookup="+lookup)
			if out, err := cmd.CombinedOutput(); err == nil || strings.Contains(string(out), "unexpected route mutation") {
				t.Fatalf("install output %q, err=%v, want lookup error before mutation", out, err)
			}
		})
	}
	removal := zoneRouteCommand(record.removal("x", dest))
	if !strings.Contains(removal, "ip route del "+owned+" ") || !strings.Contains(removal, "route show exact "+owned+") || exit $?") {
		t.Errorf("removal %q lacks the owned route or checked lookup", removal)
	}
	for name, check := range map[string]struct {
		deleteFails, showFails bool
		result                 string
		wantOK                 bool
	}{
		"absent before deletion": {deleteFails: true, wantOK: true},
		"removed":                {wantOK: true},
		"deletion refused":       {deleteFails: true, result: owned},
		"lookup failed":          {deleteFails: true, showFails: true},
	} {
		t.Run(name, func(t *testing.T) {
			del, show := "0", "0"
			if check.deleteFails {
				del = "1"
			}
			if check.showFails {
				show = "2"
			}
			const fakeIP = `ip() {
				if [ "$1" = route ] && [ "$2" = del ]; then return "$delete_status"; fi
				printf '%s' "$result"
				return "$show_status"
			}
`
			cmd := exec.CommandContext(t.Context(), "sh", "-ec", fakeIP+removal)
			cmd.Env = append(cmd.Environ(), "delete_status="+del, "show_status="+show, "result="+check.result)
			if out, err := cmd.CombinedOutput(); (err == nil) != check.wantOK {
				t.Fatalf("removal result %q, err=%v, want success=%t", out, err, check.wantOK)
			}
		})
	}
}

func TestZoneMemberAdmittedOnlyWhenCompleteForItsStart(t *testing.T) {
	agent := &testcontainers.DockerContainer{}
	for _, tc := range []struct {
		name   string
		member *zoneMemberState
		want   bool
	}{
		{"untracked", nil, false},
		{"agent started, routes pending", &zoneMemberState{startedAt: "t1", agent: agent}, false},
		{"complete", &zoneMemberState{startedAt: "t1", agent: agent, complete: true}, true},
		{"complete for an earlier start", &zoneMemberState{startedAt: "t0", agent: agent, complete: true}, false},
		{"agent removed", &zoneMemberState{startedAt: "t1", complete: true}, false},
	} {
		if got := tc.member.enrolledFor("t1"); got != tc.want {
			t.Errorf("%s: admitted %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestZoneBoundaryLeavesOutContainersItNeverEnrolled covers a container on a
// plane's bridge that the boundary has no record of, such as one attached
// without Container.WithZone, and a partial enrollment: neither is admitted,
// and neither is inspected, so the boundary needs no Docker client here.
func TestZoneBoundaryLeavesOutContainersItNeverEnrolled(t *testing.T) {
	agent := &testcontainers.DockerContainer{}
	b := &zoneBoundary{enrolled: map[string]*zoneMemberState{
		"partial": {startedAt: "t1", agent: agent},
	}}
	for _, id := range []string{"never-enrolled", "partial"} {
		admitted, err := b.admittedLocked(t.Context(), id)
		if err != nil || admitted {
			t.Errorf("%s: admitted %v, %v; want not admitted without an error", id, admitted, err)
		}
	}
}

func TestZoneBoundaryRejectsAttachmentDriftWithoutRestart(t *testing.T) {
	for _, tc := range []struct {
		name, publicAddress, publicEndpoint string
		clusterPlane                        bool
		want                                bool
	}{
		{"unchanged", "10.0.0.2", "public-old", false, true},
		{"new address", "10.0.0.7", "public-old", false, false},
		{"reconnected at the same address", "10.0.0.2", "public-new", false, false},
		{"additional plane", "10.0.0.2", "public-old", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const id = "member"
			docker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/containers/"+id+"/json") {
					t.Errorf("unexpected Docker call %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				networks := map[string]any{
					"public": map[string]string{"IPAddress": tc.publicAddress, "EndpointID": tc.publicEndpoint},
				}
				if tc.clusterPlane {
					networks["cluster"] = map[string]string{"IPAddress": "10.1.0.2", "EndpointID": "cluster-new"}
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]any{
					"Id": id, "Name": "/client",
					"State":           map[string]any{"Running": true, "StartedAt": "same-start"},
					"Config":          map[string]any{"Labels": map[string]string{zoneLabel: "a"}},
					"NetworkSettings": map[string]any{"Networks": networks},
				}); err != nil {
					t.Error(err)
				}
			}))
			defer docker.Close()
			client, err := mobycl.New(mobycl.WithHost("tcp://"+strings.TrimPrefix(docker.URL, "http://")), mobycl.WithAPIVersion("1.51"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			member := &zoneMemberState{
				startedAt: "same-start", complete: true, agent: &testcontainers.DockerContainer{},
				endpoint:    zoneEndpoint{id: id, name: "client", zone: "a", addrs: zoneAddrs("10.0.0.2", "")},
				endpointIDs: map[NetworkPlane]string{PublicNetworkPlane: "public-old"},
			}
			b := &zoneBoundary{
				settings: zoneSettings{names: []string{"a", "b"}},
				planes:   map[NetworkPlane]string{PublicNetworkPlane: "public", ClusterNetworkPlane: "cluster"},
				docker:   &testcontainers.DockerClient{Client: client},
				enrolled: map[string]*zoneMemberState{id: member},
			}
			if admitted, err := b.admittedLocked(t.Context(), id); err != nil || admitted != tc.want {
				t.Fatalf("admitted %t, err %v, want %t", admitted, err, tc.want)
			}
			ctr := &testcontainers.DockerContainer{ID: id}
			err = b.enroll(t.Context(), ctr)
			if tc.want && err != nil || !tc.want && (err == nil || !strings.Contains(err.Error(), "stop and start it")) {
				t.Fatalf("same-start enrollment error %v, want success %t", err, tc.want)
			}
			if b.enrolled[id] != member || member.endpoint.addrs[PublicNetworkPlane].String() != "10.0.0.2" {
				t.Fatal("same-start inspection replaced original cleanup state")
			}
		})
	}
}

func TestZoneInterfaceParser(t *testing.T) {
	addrs := "1: lo    inet 127.0.0.1/8 scope host lo\n42: eth0@if43    inet 10.0.0.5/16 brd 10.0.255.255 scope global eth0\n44: eth1@if45    inet 10.1.0.5/16 scope global eth1"
	if iface, err := interfaceWithAddress(addrs, netip.MustParseAddr("10.1.0.5")); err != nil || iface != "eth1" {
		t.Fatalf("interface %q %v", iface, err)
	}
	if _, err := interfaceWithAddress(addrs, netip.MustParseAddr("10.2.0.5")); err == nil {
		t.Fatal("a missing address was found")
	}
	if _, err := interfaceWithAddress(addrs+"\n46: eth2    inet 10.1.0.5/16 scope global eth2", netip.MustParseAddr("10.1.0.5")); err == nil {
		t.Fatal("an address on two interfaces was accepted")
	}
}

func TestReporterSubtreesCountTheZonesReporters(t *testing.T) {
	osds := []osdZonePlacement{
		{0, OSDConfig{Zone: "a", Host: "a-0", Rack: "r", Root: "x"}},
		{1, OSDConfig{Zone: "a", Host: "a-1", Rack: "r", Root: "x"}},
		{2, OSDConfig{Zone: "b", Host: "b-0", Root: "x"}},
	}
	for _, tc := range []struct {
		zone, level string
		want        int
	}{
		{"a", "host", 2}, {"a", "osd", 2}, {"a", "rack", 1}, {"a", "zone", 1}, {"a", "root", 1},
		{"b", "host", 1}, {"b", "rack", 0}, {"a", "datacenter", 0}, {"c", "host", 0},
	} {
		if got := reporterSubtrees(tc.zone, tc.level, osds); got != tc.want {
			t.Errorf("zone %s level %s: %d, want %d", tc.zone, tc.level, got, tc.want)
		}
	}
}

// TestZonePeersLeaveOutMembersThatCannotHoldRoutes pins that a partial
// enrollment without an agent or an interface is not planned as a peer, so
// it does not fail another member's enrollment, while a partial enrollment
// that can hold routes is.
func TestZonePeersLeaveOutMembersThatCannotHoldRoutes(t *testing.T) {
	agent := &testcontainers.DockerContainer{}
	addrs := zoneAddrs("10.0.0.2", "10.1.0.2")
	both := map[NetworkPlane]string{PublicNetworkPlane: "eth0", ClusterNetworkPlane: "eth1"}
	b := &zoneBoundary{enrolled: map[string]*zoneMemberState{
		"self":      {endpoint: zoneEndpoint{id: "self", name: "self", addrs: addrs}, agent: agent, ifaces: both},
		"complete":  {endpoint: zoneEndpoint{id: "complete", name: "complete", addrs: addrs}, agent: agent, ifaces: both, complete: true},
		"routesdue": {endpoint: zoneEndpoint{id: "routesdue", name: "routesdue", addrs: addrs}, agent: agent, ifaces: both},
		"noagent":   {endpoint: zoneEndpoint{id: "noagent", name: "noagent", addrs: addrs}, ifaces: both},
		"noiface":   {endpoint: zoneEndpoint{id: "noiface", name: "noiface", addrs: addrs}, agent: agent, ifaces: map[NetworkPlane]string{PublicNetworkPlane: "eth0"}},
	}}
	var got []string
	for _, ep := range b.endpointsExcept("self") {
		got = append(got, ep.name)
	}
	if want := []string{"complete", "routesdue"}; !slices.Equal(got, want) {
		t.Fatalf("peers %v, want %v", got, want)
	}
}

type zoneCleanupContainer struct {
	testcontainers.Container
	id          string
	docker      *fakeOwnedDocker
	calls       [][]string
	stops       int
	routeChecks []string
}

func (a *zoneCleanupContainer) GetContainerID() string { return a.id }

func (a *zoneCleanupContainer) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if a.docker.containers[a.GetContainerID()] == nil {
		return 0, nil, errors.New("route agent was removed")
	}
	a.calls = append(a.calls, slices.Clone(args))
	if slices.Equal(args, []string{"ip", "-o", "-4", "route", "show", "proto", zoneRouteProtocol}) && len(a.routeChecks) != 0 {
		result := a.routeChecks[0]
		a.routeChecks = a.routeChecks[1:]
		if result == "unavailable" {
			return 0, nil, errors.New("route table unavailable")
		}
		return 0, multiplexed(stdcopy.Stdout, result), nil
	}
	return 0, strings.NewReader(""), nil
}

func (a *zoneCleanupContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	delete(a.docker.containers, a.GetContainerID())
	a.stops++
	return nil
}

func TestZoneBoundaryRetainsUninspectedMemberUntilCleanupRetry(t *testing.T) {
	const id = "member"
	const owned = "owned-mon"
	var unavailable atomic.Bool
	unavailable.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/containers/"+id+"/json"), strings.HasSuffix(r.URL.Path, "/containers/"+owned+"/json"):
			if unavailable.Load() {
				http.Error(w, `{"message":"temporary inspect failure"}`, http.StatusInternalServerError)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/containers/"+owned+"/json") {
				http.Error(w, `{"message":"MON removed"}`, http.StatusNotFound)
				return
			}
			_, _ = io.WriteString(w, `{"Id":"member","State":{"Running":true,"StartedAt":"start"}}`)
		case strings.HasSuffix(r.URL.Path, "/containers/json"), strings.HasSuffix(r.URL.Path, "/networks"):
			_, _ = io.WriteString(w, "[]")
		default:
			t.Errorf("unexpected Docker call %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := mobycl.New(mobycl.WithHost("tcp://"+strings.TrimPrefix(server.URL, "http://")), mobycl.WithAPIVersion("1.51"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	docker := &fakeOwnedDocker{containers: map[string]map[string]string{
		id:            {"purpose": "caller", zoneLabel: "b"},
		owned:         {clusterOwnerLabel: "cluster", zoneMemberLabel: "mon.b", zoneLabel: "a"},
		"mon-agent":   {clusterOwnerLabel: "cluster", zoneBoundaryLabel: "cluster"},
		"orphan":      {clusterOwnerLabel: "cluster"},
		"route-agent": {clusterOwnerLabel: "cluster", zoneBoundaryLabel: "cluster"},
	}}
	agent := &zoneCleanupContainer{id: "route-agent", docker: docker, routeChecks: []string{"unavailable", "residual route", ""}}
	monAgent := &zoneCleanupContainer{id: "mon-agent", docker: docker}
	mon := &zoneCleanupContainer{id: owned, docker: docker}
	dest := netip.MustParseAddr("10.0.0.5")
	record := zoneRouteRecord{plane: PublicNetworkPlane, via: netip.MustParseAddr("10.0.0.250"), dev: "eth0"}
	member := (zoneInspection{name: id, startedAt: "start", labels: docker.containers[id]}).trackMember(id, "cluster", zoneAddrs("10.0.0.2", ""))
	member.agent, member.routes[dest] = agent, record
	daemon := (zoneInspection{name: owned, startedAt: "start", labels: docker.containers[owned]}).trackMember(owned, "cluster", zoneAddrs("10.0.0.3", ""))
	daemon.agent, daemon.routes[dest] = monAgent, record
	b := &zoneBoundary{docker: &testcontainers.DockerClient{Client: client}, enrolled: map[string]*zoneMemberState{id: member, owned: daemon}}

	if err := b.retireNamespacesLocked(t.Context()); err == nil {
		t.Fatal("joining member claimed an address after an inconclusive inspection")
	}
	cluster := ownedCluster("cluster", docker)
	cluster.boundary = b
	cluster.members.roster.addMonitor("b", &MonitorContainer{Container: mon, DaemonName: "b", owner: cluster})
	if err := cluster.Terminate(t.Context()); err == nil || !strings.Contains(err.Error(), "temporary inspect failure") {
		t.Fatal("inconclusive inspection allowed cleanup")
	}
	slices.Sort(docker.removed)
	if !slices.Equal(docker.removed, []string{"mon-agent", "orphan"}) || mon.stops != 1 || docker.containers[owned] != nil || docker.containers[id] == nil || docker.containers[agent.GetContainerID()] == nil {
		t.Fatalf("owner sweep after inspect failure: removed %v, remaining %v", docker.removed, docker.containers)
	}
	if b.enrolled[id] != member || member.routes[dest] != record || member.agent != agent || agent.stops != 0 || len(agent.calls) != 0 {
		t.Fatalf("failed inspection discarded cleanup state: member %+v, calls %v", member, agent.calls)
	}
	unavailable.Store(false)
	for _, want := range []string{"route table unavailable", "residual route"} {
		if err := cluster.Terminate(t.Context()); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("cleanup got %v, want %s", err, want)
		}
		if len(member.routes) != 0 || b.enrolled[id] != member || agent.stops != 0 {
			t.Fatalf("pending protocol verification lost after %s: %+v", want, member)
		}
	}
	if err := cluster.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(docker.containers) != 1 || docker.containers[id] == nil || len(b.enrolled) != 0 || agent.stops != 1 || len(agent.calls) != 4 || !strings.Contains(strings.Join(agent.calls[0], " "), zoneRouteCommand(record.removal(id, dest))) {
		t.Fatalf("retry did not remove the owned route and agent: calls %v, stops %d", agent.calls, agent.stops)
	}
}

// zoneImageContainer supplies only lookup command receipts. It does not model
// any routing or Docker behavior; native controls exercise those operations.
//
//testdouble:unit-substitute
type zoneImageContainer struct {
	testcontainers.Container
	code    int
	output  string
	failure error
	argv    []string
}

func (c *zoneImageContainer) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	c.argv = slices.Clone(args)
	return c.code, multiplexed(stdcopy.Stdout, c.output), c.failure
}

func (*zoneImageContainer) Inspect(context.Context) (*container.InspectResponse, error) {
	return &container.InspectResponse{State: &container.State{Running: true}}, nil
}

func TestZoneOperationUsesSharedImagePrerequisites(t *testing.T) {
	for _, role := range []zoneimage.Role{zoneimage.Router, zoneimage.Agent} {
		roleTool := "cat"
		if role == zoneimage.Agent {
			roleTool = "wc"
		}
		good := "sleep 1\nsh 1\n" + roleTool + " 1\nip 1\n"
		for _, tc := range []struct {
			name    string
			code    int
			output  string
			failure error
			kind    error
		}{
			{name: "present", output: good},
			{name: "missing role tool", output: strings.Replace(good, roleTool+" 1", roleTool+" 0", 1), kind: ErrImageCapability},
			{name: "missing interpreter", code: 127, kind: ErrImageCapability},
			{name: "malformed", output: "unexpected", kind: ErrNativeFailure},
			{name: "interrupted process", code: 137, output: good, kind: ErrNativeFailure},
			{name: "canceled exec", failure: context.Canceled, kind: context.Canceled},
			{name: "transport", failure: errors.New("transport disconnected"), kind: ErrEnvironmentUnavailable},
		} {
			t.Run(string(role)+"-"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctr := &zoneImageContainer{code: tc.code, output: tc.output, failure: tc.failure}
					err := (&zoneBoundary{}).checkImage(t.Context(), ctr, role)
					if !slices.Equal(ctr.argv, zoneimage.Argv(role)) {
						t.Fatalf("operation did not use shared argv: %q", ctr.argv)
					}
					if tc.kind == nil {
						if err != nil {
							t.Fatal(err)
						}
						return
					}
					if !errors.Is(err, tc.kind) {
						t.Fatalf("got %v want %v", err, tc.kind)
					}
					if tc.kind != ErrImageCapability && errors.Is(err, ErrImageCapability) {
						t.Fatalf("inconclusive command became image failure: %v", err)
					}
				})
			})
		}
	}
}
