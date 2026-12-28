//go:build all || integration

package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

type stretchEndpoint struct {
	zone, name string
	addr       netip.Addr
}

type stretchPlane struct {
	plane   ceph.NetworkPlane
	members []stretchEndpoint
	peers   map[string][]fault.NetworkPeer
}

func testStretchSplit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster := newStretchCluster(t, ceph.NetworkConfig{}.WithSeparateClusterNetwork())
	logRegionalEnvironment(t, ctx, cluster)
	obs := harness.ObserveCluster(cluster)
	waitStretchReady(t, ctx, obs)
	checkStretchQuorum(t, ctx, cluster, obs, "abc")
	a, b := harness.RegionalClient(t, ctx, cluster, "a"), harness.RegionalClient(t, ctx, cluster, "b")
	layout, err := cluster.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for site, id := range map[string]string{"a": a.GetContainerID(), "b": b.GetContainerID()} {
		if _, zone := harness.ZoneMemberByContainer(t, layout, id); zone != site {
			t.Fatalf("client %s in %s", site, zone)
		}
	}
	top := &regionalTopology{cluster: cluster, layout: layout}
	planes := stretchPlanes(t, layout)
	top.startProbes(t, ctx)
	checkRoutersUnshaped(t, ctx, top)
	baseline := stretchRouterState(t, ctx, top)

	var leases []*fault.NetworkProfileLease
	restore := func() {
		for _, lease := range slices.Backward(leases) {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			err := lease.Restore(cleanup)
			stop()
			if err != nil {
				t.Errorf("restore %s: %v", lease.Address, err)
			}
		}
		leases = nil
	}
	defer restore()
	sweep := func(phase string, cutA, cutB bool) {
		t.Logf("stretch paths: %s", phase)
		checkStretchMembership(t, ctx, top)
		checkRegionalRoutes(t, ctx, top)
		regionalLeaseStatus(t, ctx, phase, leases)
		for _, p := range planes {
			p.checkDelivery(t, ctx, top, cutA, cutB)
		}
		regionalLeaseStatus(t, ctx, phase, leases)
	}
	sweep("healthy", false, false)
	for _, site := range []string{"a", "b"} {
		for _, p := range planes {
			peers := p.peers[site]
			profile := fault.NetworkProfile{
				Plane: p.plane, HelperImage: harness.NetemImage(t),
				Direction: fault.Outbound, Loss: 100, Peers: peers,
			}
			lease, err := fault.ApplyZoneProfile(ctx, cluster, site, profile)
			if lease != nil {
				leases = append(leases, lease)
			}
			if err != nil {
				t.Fatal(err)
			}
			router := harness.ZoneRouter(t, layout, site)
			addr := router.PublicAddress
			if p.plane == ceph.ClusterNetworkPlane {
				addr = router.ClusterAddress
			}
			if lease == nil || lease.ContainerID != router.ContainerID || lease.Address != addr || lease.Loss != 100 || !slices.Equal(lease.Peers, peers) {
				t.Fatalf("wrong %s router or peer selection on %s", site, p.plane)
			}
		}
		if site == "a" {
			sweep("A to B only", true, false)
		} else {
			sweep("reciprocal", true, true)
		}
	}
	restore()
	if got := stretchRouterState(t, ctx, top); !slices.Equal(got, baseline) {
		t.Fatalf("restored router state %v, want %v", got, baseline)
	}
	sweep("restored", false, false)
	// The PGs can stay clean throughout a split while a MON is still electing.
	waitQuorumNames(t, ctx, cluster, "a", "b", "c")
	waitStretchReady(t, ctx, obs)
	checkStretchQuorum(t, ctx, cluster, obs, "abc")
}

func stretchRouterState(t *testing.T, ctx context.Context, top *regionalTopology) []string {
	var state []string
	for _, z := range top.layout.Zones {
		probe := top.routerProbes[z.Name]
		for _, addr := range []netip.Addr{z.Router.PublicAddress, z.Router.ClusterAddress} {
			dev, _, err := probe.InterfaceBytes(ctx, addr)
			if err != nil {
				t.Fatal(err)
			}
			for _, kind := range []string{"qdisc", "filter"} {
				out, err := probe.Exec(ctx, "tc", kind, "show", "dev", dev)
				if err != nil {
					t.Fatal(err)
				}
				state = append(state, fmt.Sprintf("%s %s %s: %s", z.Name, dev, kind, out))
			}
		}
	}
	return state
}

// Check the whole enrollment without depending on the control CLI during elections.
func checkStretchMembership(t *testing.T, ctx context.Context, top *regionalTopology) {
	err := faulthook.WithTopology(ctx, top.cluster, func() error {
		layout, _, _, err := faulthook.ZoneTargets(ctx, top.cluster, "a", false, false)
		if err != nil {
			return err
		}
		if !slices.EqualFunc(layout.Zones, top.layout.Zones, func(a, b ceph.Zone) bool {
			return a.Name == b.Name && a.Router == b.Router && slices.Equal(a.Members, b.Members)
		}) {
			return fmt.Errorf("stretch zone membership changed: %v", layout.Zones)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func stretchPlanes(t *testing.T, layout ceph.ZoneLayout) []stretchPlane {
	if len(layout.Unzoned) != 0 || len(layout.Zones) != 3 {
		t.Fatalf("unexpected stretch layout: %+v", layout)
	}
	public, cluster := stretchPlane{plane: ceph.PublicNetworkPlane}, stretchPlane{plane: ceph.ClusterNetworkPlane}
	for _, z := range layout.Zones {
		if _, site := harness.ZoneMember(t, layout, "mon."+z.Name); site != z.Name {
			t.Fatalf("mon.%s in %s", z.Name, site)
		}
		start := len(cluster.members)
		for _, m := range z.Members {
			if !m.PublicAddress.IsValid() || m.ClusterAddress.IsValid() != strings.HasPrefix(m.Name, "osd.") {
				t.Fatalf("unexpected plane addresses for %s", m.Name)
			}
			public.members = append(public.members, stretchEndpoint{z.Name, m.Name, m.PublicAddress})
			if m.ClusterAddress.IsValid() {
				cluster.members = append(cluster.members, stretchEndpoint{z.Name, m.Name, m.ClusterAddress})
			}
		}
		n := len(cluster.members) - start
		// C has no replication endpoint. Both data sites need local controls on both planes.
		wantOSDs := 2
		if z.Name == "c" {
			wantOSDs = 0
		}
		if len(z.Members) != 4 || n != wantOSDs {
			t.Fatalf("zone %s has %d public and %d cluster members", z.Name, len(z.Members), n)
		}
	}
	// Plan all four selections before applying any. A nil selection would
	// shape the entire interface, including the tiebreaker.
	for _, p := range []*stretchPlane{&public, &cluster} {
		p.peers = make(map[string][]fault.NetworkPeer)
		for site, opposite := range map[string]string{"a": "b", "b": "a"} {
			for _, m := range p.members {
				if m.zone == opposite {
					p.peers[site] = append(p.peers[site], fault.NetworkPeer{Addr: m.addr})
				}
			}
			if n := len(p.peers[site]); n == 0 || n > fault.MaxNetworkPeers {
				t.Fatalf("%s %s: invalid peer count %d", site, p.plane, n)
			}
		}
	}
	return []stretchPlane{public, cluster}
}

// Bind before reporting readiness. Keep the socket open across Docker execs
// and drain its queue on a local signal, independent of any return path.
const stretchReceive = `import json, os, signal, socket, sys
udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
udp.bind((sys.argv[1], 0))
port = udp.getsockname()[1]
control = socket.socket(socket.AF_UNIX)
control.bind("\0stretch-%d" % port)
control.listen(1)
if os.fork():
    print(port)
    sys.exit()
for fd in range(3):
    os.close(fd)
signal.alarm(90)
conn, _ = control.accept()
udp.settimeout(0.1)
seen = {}
while True:
    try:
        data, peer = udp.recvfrom(256)
    except socket.timeout:
        break
    seen.setdefault(peer[0], []).append(int(data))
conn.sendall(json.dumps(seen).encode())
`

const stretchSend = `import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind((sys.argv[1], 0))
for target in sys.argv[2:]:
    host, port = target.split(":")
    for seq in range(5):
        if s.sendto(str(seq).encode(), (host, int(port))) != 1:
            sys.exit("short UDP send")
`

const stretchCollect = `import socket, sys
s = socket.socket(socket.AF_UNIX)
s.settimeout(5)
s.connect("\0stretch-" + sys.argv[1])
print(s.makefile().read())
`

func (p stretchPlane) checkDelivery(t *testing.T, ctx context.Context, top *regionalTopology, cutA, cutB bool) {
	run := func(m stretchEndpoint, script string, args ...string) string {
		out, err := top.probes[m.name].Exec(ctx, append([]string{"python3", "-c", script}, args...)...)
		if err != nil {
			t.Fatalf("%s %s: %v", p.plane, m.name, err)
		}
		return out
	}
	ports := map[stretchEndpoint]string{}
	for _, m := range p.members {
		ports[m] = run(m, stretchReceive, m.addr.String())
	}
	for _, src := range p.members {
		args := []string{src.addr.String()}
		for _, dst := range p.members {
			if src != dst {
				args = append(args, dst.addr.String()+":"+ports[dst])
			}
		}
		run(src, stretchSend, args...)
	}
	for _, dst := range p.members {
		var seen map[string][]int
		if err := json.Unmarshal([]byte(run(dst, stretchCollect, ports[dst])), &seen); err != nil {
			t.Fatal(err)
		}
		if err := p.verify(dst, seen, cutA, cutB); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%s: verified %d directed paths", p.plane, len(p.members)*(len(p.members)-1))
}

func (p stretchPlane) verify(dst stretchEndpoint, seen map[string][]int, cutA, cutB bool) error {
	for _, src := range p.members {
		if src == dst {
			continue
		}
		want := []int{0, 1, 2, 3, 4}
		if cutA && src.zone == "a" && dst.zone == "b" || cutB && src.zone == "b" && dst.zone == "a" {
			want = nil
		}
		got := seen[src.addr.String()]
		slices.Sort(got)
		if !slices.Equal(got, want) {
			return fmt.Errorf("%s %s (%s) -> %s (%s): received %v, want %v", p.plane, src.name, src.zone, dst.name, dst.zone, got, want)
		}
		delete(seen, src.addr.String())
	}
	if len(seen) != 0 {
		return fmt.Errorf("unexpected senders at %s: %v", dst.name, seen)
	}
	return nil
}
