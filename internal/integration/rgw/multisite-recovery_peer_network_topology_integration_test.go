package rgw_test

import (
	"bytes"
	"context"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"

	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// This cuts only a gateway's HTTP peer bridge. Both storage clusters and local
// S3 endpoints remain running; restoring the endpoint resumes native RGW sync.
func TestMultiClusterRGWPeerNetworkTopology(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	_, rgwGateway, clusters := rgwTopologyClusters(t, ctx, 2, false)
	fixture, err := multisite.Run(ctx, rgwGateway, multisite.WithTopologyConfig(multisite.TopologyConfig{
		Zonegroup: "us", MetadataMaster: "a",
		Zones: []multisite.ZoneConfig{{Name: "a", Cluster: clusters[0]}, {Name: "b", Cluster: clusters[1]}},
	}))
	rgwTopologyCleanup(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	zones := fixture.Zones()
	if len(zones) != 2 {
		t.Fatal("two-zone fixture was not constructed")
	}
	a, b := rgwTopologyS3(t, ctx, zones[0]), rgwTopologyS3(t, ctx, zones[1])
	const bucket = "/tc-rgw-peer-network"
	createMultisiteBucket(t, ctx, fixture, a, bucket, nil)
	seed := bytes.Repeat([]byte("same native zone and local storage across a peer network cut\n"), 64)
	a.Request(t, ctx, http.MethodPut, bucket+"/seed", seed, http.StatusOK)
	waitMultisiteObject(t, ctx, b, bucket+"/seed", http.StatusOK, seed)
	rgwAssertZonegroupPeriod(t, ctx, fixture, false)
	beforePeriod, err := fixture.ZoneAdmin(ctx, "a", "period", "get", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := docker.Close(); err != nil {
			t.Error(err)
		}
	})
	gateway := zones[1].Gateway
	before, err := docker.ContainerInspect(ctx, gateway.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	local := before.Container.NetworkSettings.Networks[harness.StaticFacts(clusters[1]).NetworkName]
	if local == nil || !local.IPAddress.IsValid() || !before.Container.State.Running {
		t.Fatal("gateway local Ceph endpoint/process unavailable")
	}
	cut, err := fixture.InterruptZoneLink(ctx, "b")
	if cut != nil {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
			defer cleanupCancel()
			if err := cut.Restore(cleanupCtx); err != nil {
				t.Errorf("restore RGW HTTP peer endpoint: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	// A published endpoint can reset while the gateway is healthy on its
	// local bridge. Exercise both host clients immediately after the cut.
	fromA, fromB := []byte("new source object while HTTP peer link is cut"), []byte("new secondary object while HTTP peer link is cut")
	a.Request(t, ctx, http.MethodPut, bucket+"/from-a", fromA, http.StatusOK)
	b.Request(t, ctx, http.MethodPut, bucket+"/from-b", fromB, http.StatusOK)
	peerBridge, err := docker.NetworkInspect(ctx, cut.NetworkName, mobycl.NetworkInspectOptions{})
	if err != nil || !peerBridge.Network.Internal {
		t.Fatalf("multisite peer bridge must carry inter-zone traffic only: internal=%v err=%v", peerBridge.Network.Internal, err)
	}
	peer := before.Container.NetworkSettings.Networks[cut.NetworkName]
	if peer == nil || peer.IPAddress != cut.OriginalAddress || len(peer.Aliases) == 0 || cut.NetworkName == harness.StaticFacts(clusters[1]).NetworkName {
		t.Fatal("interruption did not identify the original peer-only endpoint")
	}
	isolated, err := docker.ContainerInspect(ctx, gateway.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	kept := isolated.Container.NetworkSettings.Networks[harness.StaticFacts(clusters[1]).NetworkName]
	if isolated.Container.NetworkSettings.Networks[cut.NetworkName] != nil || kept == nil || kept.IPAddress != local.IPAddress || !isolated.Container.State.Running || isolated.Container.State.Pid != before.Container.State.Pid {
		t.Fatal("peer cut did not retain the local endpoint and running process")
	}
	if endpoint, err := gateway.S3Endpoint(ctx); err != nil || endpoint != b.Endpoint {
		t.Fatalf("peer cut changed application endpoint: %q %v", endpoint, err)
	}
	if got := b.Request(t, ctx, http.MethodGet, bucket+"/seed", nil, http.StatusOK); !bytes.Equal(got, seed) {
		t.Fatal("isolated zone did not read its retained stored object")
	}
	if got := b.Request(t, ctx, http.MethodGet, bucket+"/from-b", nil, http.StatusOK); !bytes.Equal(got, fromB) {
		t.Fatal("isolated zone did not accept a local object write")
	}
	// Require absence throughout an interval, rather than interpreting one
	// immediate GET as evidence that the native synchronization path is cut.
	until := time.Now().Add(12 * time.Second)
	for {
		b.Request(t, ctx, http.MethodGet, bucket+"/from-a", nil, http.StatusNotFound)
		a.Request(t, ctx, http.MethodGet, bucket+"/from-b", nil, http.StatusNotFound)
		if time.Now().After(until) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	if err := cut.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cut.Restore(ctx); err != nil {
		t.Fatalf("endpoint restore not idempotent: %v", err)
	}
	restored, err := docker.ContainerInspect(ctx, gateway.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	endpoint := restored.Container.NetworkSettings.Networks[cut.NetworkName]
	if endpoint == nil || endpoint.IPAddress != peer.IPAddress || !slices.Equal(endpoint.Aliases, peer.Aliases) || !restored.Container.State.Running || restored.Container.State.Pid != before.Container.State.Pid {
		t.Fatal("restoration changed the original HTTP peer IP/aliases or restarted the gateway")
	}
	waitMultisiteObject(t, ctx, b, bucket+"/from-a", http.StatusOK, fromA)
	waitMultisiteObject(t, ctx, a, bucket+"/from-b", http.StatusOK, fromB)
	for _, zone := range fixture.Zones() {
		after, err := fixture.ZoneAdmin(ctx, zone.Name, "period", "get", "--format", "json")
		if err != nil || !bytes.Equal(after, beforePeriod) {
			t.Fatalf("peer endpoint cut changed the native committed period in %s: %v", zone.Name, err)
		}
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, false)
	t.Log("RGW peer HTTP bridge removed/restored with original IP/aliases and unchanged process/period: local reads+writes continued, cross-zone updates stayed absent during isolation, bidirectional native catch-up passed")
}

// One direction of the link between two zones' gateways is cut below RGW:
// zone b's packets to zone a's gateway port on the multisite bridge, with
// the netem helper. b's own sync reads of a stall, while a keeps reading
// from b; the zones' local endpoints and both clusters keep serving. After
// Restore, b's gateway namespace has no shaping left and connects to a's
// endpoint, and b catches up with a's object byte for byte, with the same
// gateway processes and period. While b catches up, every change in its
// answer for the object, its sync status, the data log shards on which its
// markers differ from a's data log, its bucket sync status and its sync
// errors is logged, so that a catch-up that does not finish shows where it
// stopped, and which shards lost their sync leases during the cut (issue
// 659); a lost lease is reported, not accepted. The gateways run with a
// sync lease period of zoneLinkLeasePeriod, which the cut does not come
// near. It needs the netem helper
// (CEPH_TEST_NETEM_IMAGE, by default fault.NetemHelperImage) and an engine
// that grants it NET_ADMIN.
//
// zoneLinkLeasePeriod isolates the network cut from sync lease expiry.
// Zone b cannot renew leases while its reads of a's data log stall. The
// cut lasts about 42 seconds and TCP retransmission after Restore can take
// as long again. A gateway renews halfway through each period, so the
// fixture's usual 30 seconds can leave only 15 seconds before expiry.
// Losing a lease mid-batch can advance a shard's marker past unsynced
// entries. Five minutes leaves at least two and a half minutes to renew.
const zoneLinkLeasePeriod = 5 * time.Minute

func TestMultiClusterRGWZoneLinkPathCut(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	netem := harness.NetemImage(t)
	_, rgwGateway, clusters := rgwTopologyClusters(t, ctx, 2, false)
	fixture, err := multisite.Run(ctx, rgwGateway, multisite.WithTopologyConfig(multisite.TopologyConfig{
		Zonegroup: "us", MetadataMaster: "a",
		Zones:  []multisite.ZoneConfig{{Name: "a", Cluster: clusters[0]}, {Name: "b", Cluster: clusters[1]}},
		Timing: multisite.TimingProfile{SyncLeasePeriod: zoneLinkLeasePeriod},
	}))
	rgwTopologyCleanup(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	zones := fixture.Zones()
	if len(zones) != 2 {
		t.Fatal("two-zone fixture was not constructed")
	}
	a, b := rgwTopologyS3(t, ctx, zones[0]), rgwTopologyS3(t, ctx, zones[1])
	const bucket = "/tc-rgw-zone-link-path"
	createMultisiteBucket(t, ctx, fixture, a, bucket, nil)
	seed := bytes.Repeat([]byte("synced in both directions before one direction is cut\n"), 64)
	a.Request(t, ctx, http.MethodPut, bucket+"/seed", seed, http.StatusOK)
	waitMultisiteObject(t, ctx, b, bucket+"/seed", http.StatusOK, seed)
	beforePeriod, err := fixture.ZoneAdmin(ctx, "a", "period", "get", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	pids := map[string]int{}
	for _, zone := range zones {
		state, err := zone.Gateway.State(ctx)
		if err != nil || !state.Running {
			t.Fatalf("gateway of zone %s: %+v, %v", zone.Name, state, err)
		}
		pids[zone.Name] = state.Pid
	}

	// zone b's gateway logs its sync at level 20, read when it does not
	// catch up.
	debug, err := zoneLinkGatewayExec(ctx, zones[1].Gateway, `for s in /var/run/ceph/*.asok; do ceph --admin-daemon "$s" config set debug_rgw_sync 20/20; done`)
	t.Logf("zone b's gateway debug_rgw_sync 20: %s, %v", debug, err)
	// A probe in zone b's gateway namespace reads its qdiscs and connects
	// to a's endpoint after Restore.
	probe := harness.NewZoneProbe(t, ctx, "zone b gateway", zones[1].Gateway.GetContainerID())
	lease, err := fixture.ApplyZoneLinkProfile(ctx, "b", "a", fault.NetworkProfile{HelperImage: netem, Loss: 100})
	if lease != nil {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
			defer cleanupCancel()
			if err := lease.Restore(cleanupCtx); err != nil {
				t.Errorf("restore the zone link cut: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	cutAt := time.Now()
	status, err := lease.Status(ctx)
	if err != nil || !status.Applied || status.Loss != 100 || len(lease.Peers) != 1 || lease.Peers[0].Port != 7480 ||
		lease.ContainerID != zones[1].Gateway.GetContainerID() || lease.NetworkName == harness.StaticFacts(clusters[1]).NetworkName {
		t.Fatalf("zone link cut %+v: status %+v, %v", lease, status, err)
	}
	fromA, fromB := []byte("written in zone a while b cannot read from a"), []byte("written in zone b while a still reads from b")
	a.Request(t, ctx, http.MethodPut, bucket+"/from-a", fromA, http.StatusOK)
	b.Request(t, ctx, http.MethodPut, bucket+"/from-b", fromB, http.StatusOK)
	if got := b.Request(t, ctx, http.MethodGet, bucket+"/seed", nil, http.StatusOK); !bytes.Equal(got, seed) {
		t.Fatal("zone b did not read its retained object during the cut")
	}
	// The unselected direction: a reads b's new object from b's gateway,
	// while b, every second, still lacks a's object. The absence is timed
	// from b's first 404 after a's PUT to its last one before Restore, and
	// lasts at least 12 seconds while the other checks run; the cut ends as
	// soon as both directions are shown and that time is reached.
	missing := 0
	var firstAbsent, lastAbsent time.Time
	lacks := func() {
		t.Helper()
		b.Request(t, ctx, http.MethodGet, bucket+"/from-a", nil, http.StatusNotFound)
		lastAbsent = time.Now()
		if missing == 0 {
			firstAbsent = lastAbsent
		}
		missing++
	}
	for {
		lacks()
		status, body, err := zoneLinkGet(ctx, a, bucket+"/from-b")
		if err == nil && status == http.StatusOK && bytes.Equal(body, fromB) {
			break
		}
		if time.Since(cutAt) > 3*time.Minute {
			t.Fatalf("zone a did not read b's object during the cut: HTTP %d, %d bytes, %v", status, len(body), err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	readBack := time.Since(cutAt).Round(time.Millisecond)
	// The selected direction: b's native sync status, read by its CLI
	// client, which is not cut, compares a's log with b's markers and finds
	// shards behind, while a has caught up with b; and b still does not
	// get the object. Each zone's status is its own read, so the two
	// directions are two observations, not one state of both zones.
	behind, err := harness.Observe(ctx, 3*time.Minute, time.Minute, 2*time.Second, func(probeCtx context.Context) (zoneLinkSync, bool, error) {
		var seen zoneLinkSync
		lacks()
		status, err := fixture.SyncStatus(probeCtx, "b")
		if err != nil {
			return seen, false, err
		}
		if seen.fromA, err = (expect.MultisiteDataSync{Zone: "b", Source: "a", State: expect.MultisiteDataSyncBehind}).Evaluate(status); err != nil {
			return seen, false, err
		}
		if status, err = fixture.SyncStatus(probeCtx, "a"); err != nil {
			return seen, false, err
		}
		if seen.fromB, err = (expect.MultisiteDataSync{Zone: "a", Source: "b", State: expect.MultisiteDataSyncCaughtUp}).Evaluate(status); err != nil {
			return seen, false, err
		}
		return seen, seen.fromA.Matched && seen.fromB.Matched, nil
	})
	if err != nil {
		t.Fatalf("sync status during the cut: %v; %v: %v", behind.Value.fromA, behind.Value.fromB, err)
	}
	for time.Since(firstAbsent) < 12*time.Second {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
		lacks()
	}
	// The last 404, right before Restore.
	lacks()
	absent := lastAbsent.Sub(firstAbsent).Round(time.Millisecond)
	cut, err := lease.Status(ctx)
	if err != nil || !cut.Applied || cut.Drops == 0 {
		t.Fatalf("netem status during the cut: %+v, %v", cut, err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	window := time.Since(cutAt).Round(time.Millisecond)
	restored := time.Now()
	qdiscs, err := probe.Exec(ctx, "tc", "qdisc", "show", "dev", lease.Interface)
	if err != nil {
		t.Fatal(err)
	}
	filters, err := probe.Exec(ctx, "tc", "filter", "show", "dev", lease.Interface)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(qdiscs, "netem") || filters != "" {
		t.Fatalf("Restore left shaping on %s: qdiscs %q, filters %q", lease.Interface, qdiscs, filters)
	}
	peer := netip.AddrPortFrom(lease.Peers[0].Addr, lease.Peers[0].Port)
	reach, err := probe.ConnectRTT(ctx, peer, 5, 2*time.Second)
	if err != nil || reach.OK != reach.Requested {
		t.Fatalf("zone b's gateway cannot reach a's endpoint %s after Restore: %s, %v", peer, reach, err)
	}
	t.Logf("after Restore: %s qdiscs %q, no filters; zone b's gateway connects to %s: %s", lease.Interface, qdiscs, peer, reach)
	gatewayState := func(shards []int) zoneLinkGateway {
		return zoneLinkGatewayState(ctx, probe, zones[1].Gateway, peer, cutAt, strings.TrimPrefix(bucket, "/"), shards)
	}
	if last, gateway, ok := zoneLinkCatchUp(t, ctx, fixture, b, strings.TrimPrefix(bucket, "/"), "from-a", fromA, 3*time.Minute, gatewayState); !ok {
		// A lost lease is reported to help attribute the failure (see
		// zoneLinkLeasePeriod); it is not accepted as a cause.
		t.Fatalf("zone b did not catch up with a within 3m0s of Restore, %s after a cut of %s with a sync lease period of %s: object %s; %s; data log shards behind a: %s; shards that lost their sync lease since the cut: %v",
			time.Since(restored).Round(time.Second), window, zoneLinkLeasePeriod, last.Object, last.Status, last.lag(), gateway.lostLeases())
	}
	caughtUp := time.Since(restored).Round(time.Millisecond)
	t.Logf("zone b's gateway sync leases since the cut of %s (lease period %s): %s", window, zoneLinkLeasePeriod, readZoneLinkLog(ctx, zones[1].Gateway, cutAt).leases())
	synced, err := fixture.WaitSyncReady(ctx, "b", "a")
	if err != nil {
		t.Fatalf("zone b's sync status after Restore: %+v: %v", synced.DataSources, err)
	}
	recovered, err := expect.MultisiteDataSync{Zone: "b", Source: "a", State: expect.MultisiteDataSyncCaughtUp}.Evaluate(synced)
	if err != nil || !recovered.Matched {
		t.Fatalf("zone b's data sync after Restore: %v: %v", recovered, err)
	}
	for _, zone := range fixture.Zones() {
		state, err := zone.Gateway.State(ctx)
		if err != nil || !state.Running || state.Pid != pids[zone.Name] {
			t.Fatalf("gateway of zone %s after the cut: %+v, %v (pid before %d)", zone.Name, state, err, pids[zone.Name])
		}
		after, err := fixture.ZoneAdmin(ctx, zone.Name, "period", "get", "--format", "json")
		if err != nil || !bytes.Equal(after, beforePeriod) {
			t.Fatalf("the zone link cut changed the committed period in %s: %v", zone.Name, err)
		}
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, false)
	if got := a.Request(t, ctx, http.MethodGet, bucket+"/from-a", nil, http.StatusOK); !bytes.Equal(got, fromA) {
		t.Fatal("zone a lost its own object")
	}
	t.Logf("RGW_ZONE_LINK_PATH_RECEIPT zone b's gateway %.12s on %s dropped %d packets to %v for %s through filters %s: zone a read b's %d bytes within %s of the cut and its data sync from b was caught up, while b's data sync from a had %d of %d shards behind and b lacked a's object in %d reads over %s from its first 404 to its last before Restore; after Restore b read a's %d bytes after %s, its data sync from a was caught up (%+v), and both gateways kept their processes and the period",
		lease.ContainerID, lease.NetworkName, cut.Drops, lease.Peers, window, cut.Filters, len(fromB), readBack,
		behind.Value.fromA.Stream.BehindShards, behind.Value.fromA.Stream.Shards, missing, absent, len(fromA), caughtUp, recovered.Stream)
}
