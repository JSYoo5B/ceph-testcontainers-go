package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	dockernetwork "github.com/moby/moby/api/types/network"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func testRegionalZoneFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	zones := harness.RegionalZoneConfig(t).WithZones("a", "b", "c").
		WithMonitorZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "c", Zone: "c"}).
		WithManagerZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "extra", Zone: "c"})
	cluster := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(zones),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
			ceph.OSDConfig{Zone: "a", Host: "host-a"}, ceph.OSDConfig{Zone: "b", Host: "host-b"}, ceph.OSDConfig{Zone: "c", Host: "host-c"}).WithPoolDefaults(3, 2)), ceph.WithStartupTimeout(5*time.Minute))
	top := &regionalTopology{cluster: cluster, observer: harness.ObserveCluster(cluster), helper: harness.NetemImage(t), separatePlanes: true}
	extra, err := cluster.AddManager(ctx, "extra")
	if err != nil {
		t.Fatal(err)
	}
	top.readLayout(t, ctx, "added manager")
	if top.zoneOf["mgr.extra"] != "c" {
		t.Fatal("manager placement")
	}
	if err := extra.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	clients := map[string]testcontainers.Container{}
	for _, z := range []string{"a", "b", "c"} {
		clients[z] = harness.RegionalClient(t, ctx, cluster, z)
	}
	top.pool, err = cluster.CreatePool(ctx, ceph.PoolConfig{Name: regionalPool, PGNum: 1, Replicas: 3, MinSize: 2, Application: "rados", FailureDomain: "zone"})
	if err != nil {
		t.Fatal(err)
	}
	if err := top.observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	top.readLayout(t, ctx, "distributed")
	if top.zoneOf["mgr.extra"] != "" || len(top.layout.Unzoned) != 0 {
		t.Fatal("stale registration")
	}
	for _, z := range []string{"a", "b", "c"} {
		if top.zoneOf["mon."+z] != z || z != "c" && top.zoneOf["mgr."+z] != z {
			t.Fatal(top.zoneOf)
		}
	}
	majority := clients["c"]
	active := regionalQuorum(t, ctx, majority, "", "")
	native := checkRegionalAdvertised(t, ctx, top)
	if native.ActiveManager.Name != active || len(native.StandbyManagers) != 1 {
		t.Fatal(native)
	}
	target := top.zoneOf["mgr."+active]
	other := top.zoneOf["mgr."+native.StandbyManagers[0]]
	harness.ExecOutput(t, ctx, majority, "sh", "-ec", "printf regional | rados -p tc-regional put original -")
	requirePartitionStat(t, ctx, "client-"+target, clients[target], regionalPool, "original", 8, false)
	regionalMonitorCommand(t, ctx, clients[target], false)
	top.startProbes(t, ctx)
	checkRegionalRoutes(t, ctx, top)
	regionalControlDelay(t, ctx, top, native, target, other)
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	for _, mode := range []string{"isolate", "pause", "crash"} {
		t.Log("applying", mode, target)
		inspect := func(id string) (string, bool, bool) {
			info, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
			if err != nil {
				t.Fatal(err)
			}
			s := info.Container.State
			return s.StartedAt, s.Running, s.Paused
		}
		before := map[string]string{}
		for _, z := range top.layout.Zones {
			for _, m := range z.Members {
				before[m.ContainerID], _, _ = inspect(m.ContainerID)
			}
		}
		apply := map[string]func(context.Context, *ceph.Container, string) (*fault.ZoneLease, error){"isolate": fault.IsolateZone, "pause": fault.PauseZone, "crash": fault.CrashZone}[mode]
		lease, err := apply(ctx, cluster, target)
		if lease != nil {
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
				defer stop()
				if err := lease.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		check := func(restored bool) {
			for _, z := range top.layout.Zones {
				for _, m := range z.Members {
					changed := z.Name == target && (m.Name == "mon."+target || m.Name == "mgr."+target || m.ClusterAddress.IsValid())
					start, running, paused := inspect(m.ContainerID)
					if running == (!restored && changed && mode == "crash") || paused != (!restored && changed && mode == "pause") || restored && (start != before[m.ContainerID]) != (changed && mode == "crash") {
						t.Fatalf("%s restored=%t %s running=%t paused=%t start %s -> %s", mode, restored, m.Name, running, paused, before[m.ContainerID], start)
					}
				}
			}
		}
		check(false)
		old := ""
		if mode == "isolate" {
			old = active

			regionalPlaneCut(t, ctx, top, native, target, other)
		}
		regionalQuorum(t, ctx, majority, target, old)
		if mode == "isolate" {
			regionalMonitorCommand(t, ctx, clients[target], true)
		}
		harness.ExecOutput(t, ctx, clients[other], "sh", "-ec", "printf regional | rados -p tc-regional put "+mode+" -")
		requirePartitionStat(t, ctx, "client-c", majority, regionalPool, mode, 8, false)
		for range 2 {
			if err := lease.Restore(ctx); err != nil {
				t.Fatal(err)
			}
		}
		check(true)
		regionalMonitorCommand(t, ctx, clients[target], false)
		regionalQuorum(t, ctx, majority, "", "")
		if err := top.observer.WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
		for _, obj := range []string{"original", mode} {
			if got := harness.ExecOutput(t, ctx, clients[target], "rados", "-p", regionalPool, "get", obj, "-"); got != "regional" {
				t.Fatalf("read %q", got)
			}
		}
		top.readLayout(t, ctx, "restored "+mode)
		if len(top.layout.Unzoned) != 0 {
			t.Fatal(top.layout.Unzoned)
		}
		if mode == "crash" {
			top.startProbes(t, ctx)
		}
		checkRegionalRoutes(t, ctx, top)
	}
}

func regionalQuorum(t *testing.T, ctx context.Context, client testcontainers.Container, missing, old string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	want := slices.DeleteFunc([]string{"a", "b", "c"}, func(z string) bool { return z == missing })
	for {
		code, out, err := regionalExec(ctx, client, "ceph", "--connect-timeout", "6", "status", "-f", "json")
		// The status summary can list standby names as strings. Only mgr
		// dump supplies the manager records used for this assertion.
		var status struct {
			Quorum []string `json:"quorum_names"`
		}
		var m struct {
			Active    string `json:"active_name"`
			Available bool
			Standbys  []struct{ Name string }
		}
		mgrCode, mgrOut, mgrErr := regionalExec(ctx, client, "ceph", "--connect-timeout", "6", "mgr", "dump", "-f", "json")
		if err == nil && code == 0 && json.Unmarshal([]byte(out), &status) == nil && mgrErr == nil && mgrCode == 0 && json.Unmarshal([]byte(mgrOut), &m) == nil {
			slices.Sort(status.Quorum)
			if slices.Equal(status.Quorum, want) && m.Available && m.Active != "" && m.Active != old && m.Active != missing && (missing != "" || len(m.Standbys) == 1 && m.Standbys[0].Name != m.Active) {
				t.Logf("quorum %v active %s standbys %v", status.Quorum, m.Active, m.Standbys)
				return m.Active
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("want quorum %v: status (%d, %v) %s, mgr dump (%d, %v) %s", want, code, err, out, mgrCode, mgrErr, mgrOut)
		case <-time.After(2 * time.Second):
		}
	}
}

func regionalControlDelay(t *testing.T, ctx context.Context, top *regionalTopology, n ceph.DaemonAddresses, target, other string) {
	t.Helper()
	ports := map[string]netip.AddrPort{}
	for _, d := range append(slices.Clone(n.Monitors), *n.ActiveManager) {
		addr, err := harness.EntityAddrPort(d.Addrs, "v2")
		if err != nil {
			t.Fatal(err)
		}
		ports[addr.Addr().String()] = addr
	}
	endpoint := func(name string) netip.AddrPort {
		m, _ := harness.ZoneMember(t, top.layout, name)
		return ports[m.PublicAddress.String()]
	}
	paths := []regionalPath{
		{"mon-mon", "mon." + other, endpoint("mon." + target), true},
		{"mon-mgr", "mon." + other, endpoint("mgr." + target), true},
		{"local", "mon." + target, endpoint("mgr." + target), false},
		{"unaffected", "mon." + other, endpoint("mon.c"), false},
	}
	phase := func(label string) map[string]harness.ZoneRTT {
		return regionalProbePhase(t, ctx, top, label, paths, regionalSamples, time.Second)
	}
	base := phase("base")
	var leases []*fault.NetworkProfileLease
	for i, z := range []string{target, other} {
		p := fault.NetworkProfile{HelperImage: top.helper, Plane: ceph.PublicNetworkPlane, Delay: regionalOneWay}
		if z == other {
			p.Peers = []fault.NetworkPeer{{Addr: paths[0].To.Addr()}, {Addr: paths[1].To.Addr()}}
		}
		l, err := fault.ApplyZoneProfile(ctx, top.cluster, z, p)
		if l != nil {
			leases = append(leases, l)
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := l.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		regionalJudge(t, paths, base, phase("delay "+z), time.Duration(i+1)*regionalOneWay)
	}
	regionalRestore(t, ctx, leases)
	restored := phase("restored")
	for _, p := range paths {
		if err := harness.CheckZoneControl(base[p.Name], restored[p.Name]); err != nil {
			t.Fatal(err)
		}
	}
}

func regionalPlaneCut(t *testing.T, ctx context.Context, top *regionalTopology, n ceph.DaemonAddresses, target, other string) {
	t.Helper()
	osds := map[string]ceph.OSDAddress{}
	for _, o := range n.OSDs {
		osds[top.zoneOf[fmt.Sprintf("osd.%d", o.ID)]] = o
	}
	for _, pair := range [][2]string{{target, other}, {other, target}, {other, "c"}} {
		src, dst := osds[pair[0]], osds[pair[1]]
		for _, vector := range [][]ceph.EntityAddress{dst.Public, dst.Cluster} {
			addr, err := harness.EntityAddrPort(vector, "v2")
			if err != nil {
				t.Fatal(err)
			}
			result, err := top.probes[fmt.Sprintf("osd.%d", src.ID)].ConnectRTT(ctx, addr, 3, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if pair[1] == "c" {
				err = harness.ZoneComplete(result)
			} else {
				err = harness.CheckZoneCut(result, netip.Addr{})
			}
			if err != nil {
				t.Fatalf("%v %v: %v", pair, addr, err)
			}
		}
	}
}

// A single MON shares its container with the control CLI.
func testRegionalZoneLeaseOwnership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	c := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(harness.RegionalZoneConfig(t).WithMonitorZones(ceph.DaemonZone{Name: "a", Zone: "b"}).WithManagerZones(ceph.DaemonZone{Name: "a", Zone: "b"})), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()))
	mgrs, err := c.Managers(ctx)
	if err != nil || len(mgrs) != 1 {
		t.Fatalf("managers: %v %v", mgrs, err)
	}
	if err := mgrs[0].Stop(ctx, nil); err != nil {
		t.Fatal(err)
	}
	prior, err := fault.ApplyZoneProfile(ctx, c, "b", fault.NetworkProfile{HelperImage: harness.NetemImage(t), Plane: ceph.PublicNetworkPlane, Delay: regionalOneWay})
	if err != nil {
		t.Fatal(err)
	}
	partial, err := fault.IsolateZone(ctx, c, "b")
	if err == nil || partial == nil {
		t.Fatalf("expected partial isolation: %v %v", partial, err)
	}
	if err := partial.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := fault.ApplyZoneProfile(ctx, c, "b", fault.NetworkProfile{HelperImage: harness.NetemImage(t), Plane: ceph.PublicNetworkPlane, Delay: regionalOneWay}); err == nil {
		t.Fatal("lost prior fault")
	}
	if err := prior.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	for _, apply := range []func(context.Context, *ceph.Container, string) (*fault.ZoneLease, error){fault.PauseZone, fault.CrashZone} {
		lease, err := apply(ctx, c, "b")
		if err != nil {
			t.Fatal(err)
		}
		if err := lease.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		state, err := mgrs[0].State(ctx)
		if err != nil || state.Running {
			t.Fatalf("pre-stopped manager: %v %v", state, err)
		}
	}
	held, err := fault.PauseZone(ctx, c, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := held.Restore(ctx); err != nil {
		t.Fatal(err)
	}
}

// The services share an OSD-free zone with an external client. The client
// and the control daemon must survive both process faults unchanged.
func testRegionalZoneServices(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	c := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(harness.RegionalZoneConfig(t)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(ceph.OSDConfig{Zone: "a", Host: "host-a"}).WithPoolDefaults(1, 1)))
	fs, err := cephfs.Start(ctx, c, cephfs.Config{}, c.WithZone("b"))
	if err != nil {
		t.Fatal(err)
	}
	gw, err := rgw.Start(ctx, c, rgw.Config{}, c.WithZone("b"))
	if err != nil {
		t.Fatal(err)
	}
	client := harness.RegionalClient(t, ctx, c, "b")
	for _, crash := range []bool{false, true} {
		apply := fault.PauseZone
		if crash {
			apply = fault.CrashZone
		}
		lease, err := apply(ctx, c, "b")
		if lease != nil {
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
				defer stop()
				if err := lease.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, ctr := range []testcontainers.Container{fs.Container, gw.Container} {
			state, err := ctr.State(ctx)
			if err != nil || state.Running == crash || state.Paused == crash {
				t.Fatalf("crash=%t service state %+v: %v", crash, state, err)
			}
		}
		harness.ExecOutput(t, ctx, client, "ceph", "--connect-timeout", "10", "status")
		if err := lease.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		if err := fs.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
		layout, err := c.Zones(ctx)
		if err != nil || len(layout.Unzoned) != 0 {
			t.Fatalf("restored layout %v: %v", layout.Unzoned, err)
		}
		for _, ctr := range []testcontainers.Container{fs.Container, gw.Container} {
			if _, zone := harness.ZoneMemberByContainer(t, layout, ctr.GetContainerID()); zone != "b" {
				t.Fatal(zone)
			}
			state, err := ctr.State(ctx)
			if err != nil || !state.Running || state.Paused {
				t.Fatalf("restored daemon %+v: %v", state, err)
			}
		}
	}
}

// A minority MON can still authenticate a fresh session briefly. Ask the
// monitors for their live quorum rather than inferring it from object I/O.
func regionalMonitorCommand(t *testing.T, ctx context.Context, client testcontainers.Container, cut bool) {
	t.Helper()
	const probe = `import subprocess
try:
    result = subprocess.run(["ceph", "quorum_status", "-f", "json"], timeout=15, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
except subprocess.TimeoutExpired:
    print("quorum timeout")
else:
    result.check_returncode()
    import json
    assert json.loads(result.stdout)["quorum_names"]
    print("quorum reached")
`
	code, out, err := regionalExec(ctx, client, "python3", "-c", probe)
	want := "quorum reached"
	if cut {
		want = "quorum timeout"
	}
	if err != nil || code != 0 || out != want {
		t.Fatalf("fresh client wants %s, got %d %q: %v", want, code, out, err)
	}
	t.Log(out)
}

// A client enrolling during a crash can take the MON's released address.
// Restore must leave that client alone and retry the exact endpoint later.
func testRegionalZoneMonitorAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	zones := harness.RegionalZoneConfig(t).WithZones("a", "b", "c").WithMonitorZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "c", Zone: "c"})
	c := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithNoInitialManagers().WithNoInitialOSDs()))
	observer := harness.ObserveCluster(c)
	for _, zone := range []string{"b", "a"} {
		layout, err := c.Zones(ctx)
		if err != nil {
			t.Fatal(err)
		}
		mon, _ := harness.ZoneMember(t, layout, "mon."+zone)
		lease, err := fault.CrashZone(ctx, c, zone)
		if lease != nil {
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
				defer stop()
				if err := lease.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		image, _ := harness.IntegrationImages(t)
		client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), c.WithClient(), c.WithZone("c"), ceph.WithIdleEntrypoint(), testcontainers.WithEndpointSettingsModifier(func(endpoints map[string]*dockernetwork.EndpointSettings) {
			for _, ep := range endpoints {
				ep.IPAMConfig = &dockernetwork.EndpointIPAMConfig{IPv4Address: mon.PublicAddress}
			}
		}))
		if client != nil {
			testcontainers.CleanupContainer(t, client)
		}
		if err != nil {
			t.Fatal(err)
		}
		addr, err := client.ContainerIP(ctx)
		if err != nil || addr != mon.PublicAddress.String() {
			t.Fatalf("client address %s, want %s: %v", addr, mon.PublicAddress, err)
		}
		if err := lease.Restore(ctx); err == nil {
			t.Fatalf("restored mon.%s while client holds %s", zone, addr)
		} else {
			t.Logf("occupied mon.%s address: %v", zone, err)
		}
		if err := client.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := lease.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		for {
			status, err := observer.QuorumStatus(ctx)
			if err == nil && len(status.QuorumNames) == 3 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("mon.%s quorum %v: %v", zone, status.QuorumNames, err)
			case <-time.After(time.Second):
			}
		}
		layout, err = c.Zones(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got, where := harness.ZoneMember(t, layout, "mon."+zone)
		if where != zone || got != mon || len(layout.Unzoned) != 0 {
			t.Fatalf("restored %+v in %s, want %+v in %s, unzoned %v", got, where, mon, zone, layout.Unzoned)
		}
	}
}

// A MON that cannot start leaves its address free. Restore must not start the
// zone's manager then, because Docker can give the manager that address.
func testRegionalZoneMonitorStartFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	zones := harness.RegionalZoneConfig(t).WithZones("a", "b", "c").
		WithMonitorZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "c", Zone: "c"}).
		WithManagerZones(ceph.DaemonZone{Name: "a", Zone: "b"})
	c := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithNoInitialOSDs()))
	layout, err := c.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := harness.ZoneMember(t, layout, "mon.b")
	monitors, err := c.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(monitors, func(m *ceph.MonitorContainer) bool { return m.GetContainerID() == want.ContainerID })
	managers, err := c.Managers(ctx)
	if err != nil || len(managers) != 1 || i < 0 {
		t.Fatalf("monitors %v, managers %v: %v", monitors, managers, err)
	}
	mon, mgr := monitors[i], managers[0]
	lease, err := fault.CrashZone(ctx, c, "b")
	if lease != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := lease.Restore(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	// Docker refuses to start a container whose entrypoint is not executable.
	const shell = "/usr/bin/sh"
	if err := mon.CopyToContainer(ctx, nil, shell, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(ctx); err == nil {
		t.Fatal("restored a MON without an executable entrypoint")
	} else {
		t.Logf("failed MON start: %v", err)
	}
	state, err := mgr.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Running {
		addr, err := mgr.ContainerIP(ctx)
		t.Errorf("manager started at %q while mon.b at %s was down: %v", addr, want.PublicAddress, err)
	}
	if err := mon.CopyToContainer(ctx, []byte("#!/usr/bin/bash\nexec /usr/bin/bash --posix \"$@\"\n"), shell, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatalf("retry after repairing mon.b: %v", err)
	}
	observer := harness.ObserveCluster(c)
	for {
		status, err := observer.QuorumStatus(ctx)
		if err == nil && len(status.QuorumNames) == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("quorum %v: %v", status.QuorumNames, err)
		case <-time.After(time.Second):
		}
	}
	layout, err = c.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, where := harness.ZoneMember(t, layout, "mon.b")
	if where != "b" || got != want || len(layout.Unzoned) != 0 {
		t.Fatalf("restored %+v in %s, want %+v in b, unzoned %v", got, where, want, layout.Unzoned)
	}
	if state, err := mgr.State(ctx); err != nil || !state.Running {
		t.Fatalf("restored manager %+v: %v", state, err)
	}
}
