// Package zoneisolation tests that a service keeps acknowledging writes while
// one of three availability zones has lost its network.
package zoneisolation

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestWriteDuringZoneIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()

	// Start one cluster across zones a, b and c. Each zone has a monitor and
	// an OSD. The manager and the fixture's own CLI are in zone a.
	zones := ceph.ZoneConfig{}.WithZones("a", "b", "c").WithQuorumZone("a").
		WithHelperImage(fault.NetemHelperImage).
		WithMonitorZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "c", Zone: "c"})
	layout := ceph.ClusterConfig{}.WithMonitorCount(3).WithInitialOSDs(
		ceph.OSDConfig{Zone: "a", Host: "host-a"},
		ceph.OSDConfig{Zone: "b", Host: "host-b"},
		ceph.OSDConfig{Zone: "c", Host: "host-c"},
	).WithPoolDefaults(3, 2)
	cluster, err := ceph.Run(ctx, image, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(layout),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()))
	// Register cleanup before checking the error: a failed start can leave
	// containers behind.
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		t.Fatal(err)
	}

	// Build the go-ceph client from ./client and start it inside the zones. A
	// process on the Docker host would reach every daemon without crossing the
	// zone boundary, so it would never notice the fault.
	source := "zoneisolation/client"
	buildLog := &bytes.Buffer{}
	startClient := func(zone string) testcontainers.Container {
		t.Helper()
		buildLog.Reset()
		client, err := testcontainers.Run(ctx, "",
			testcontainers.WithDockerfile(testcontainers.FromDockerfile{
				Context: "..", Dockerfile: "client.Dockerfile",
				BuildArgs: map[string]*string{"CLIENT": &source},
				Repo:      "ceph-walkthrough-zoneisolation", Tag: "latest", KeepImage: true,
				BuildLogWriter: buildLog,
			}),
			cluster.WithClient(), cluster.WithZone(zone), ceph.WithIdleEntrypoint())
		testcontainers.CleanupContainer(t, client)
		if err != nil {
			t.Fatalf("start the client in zone %s: %v\n%s", zone, err, buildLog)
		}
		return client
	}
	// Every call is a new process with a new connection.
	command := func(client testcontainers.Container, argv ...string) (string, error) {
		result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
			Argv: argv, Timeout: time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20,
		})
		if err != nil {
			return "", err
		}
		if result.ExitCode != 0 {
			return "", fmt.Errorf("%s: exit code %d: %s", argv[0], result.ExitCode, result.Stderr)
		}
		return string(result.Stdout), nil
	}

	const isolated = "c"
	majority, minority := startClient("b"), startClient(isolated)

	// Three copies in three zones. Two of them are enough to accept a write,
	// so the pool can lose one zone.
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
		Name: "orders", Application: "rados", Replicas: 3, MinSize: 2, FailureDomain: "zone",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	const object, before, during = "order-42", "accepted", "shipped"
	if _, err := command(majority, "client", "write", pool.Name, object, before); err != nil {
		t.Fatal(err)
	}
	for zone, client := range map[string]testcontainers.Container{"b": majority, isolated: minority} {
		if got, err := command(client, "client", "read", pool.Name, object); err != nil || got != before {
			t.Fatalf("zone %s reads %q before the fault, want %q: %v", zone, got, before, err)
		}
	}

	// Find the OSDs that hold the object and the zones they are in.
	placement, err := pool.ObjectPlacement(ctx, "", object)
	if err != nil {
		t.Fatal(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	copies := map[string]int{}
	var isolatedOSD *ceph.OSDContainer
	for _, osd := range osds {
		if slices.Contains(placement.Acting, osd.ID) {
			copies[osd.Placement().Zone]++
		}
		if osd.Placement().Zone == isolated {
			isolatedOSD = osd
		}
	}
	if len(copies) != 3 || isolatedOSD == nil {
		t.Fatalf("copies of %s by zone: %v, want one in each of three zones", object, copies)
	}
	t.Logf("PG %s keeps %q on OSDs %v, one in each zone", placement.PGID, object, placement.Acting)

	// Connect from the client in the isolated zone to a monitor. Its own
	// zone's monitor is the control: that path does not cross the boundary.
	topology, err := cluster.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	monitors := map[string]string{}
	for _, zone := range topology.Zones {
		for _, member := range zone.Members {
			if member.Name == "mon."+zone.Name {
				monitors[zone.Name] = member.PublicAddress.String()
			}
		}
	}
	connect := func(zone string) error {
		_, err := command(minority, "python3", "-c",
			"import socket,sys; socket.create_connection((sys.argv[1], 3300), 3).close()", monitors[zone])
		return err
	}
	for _, zone := range []string{"a", isolated} {
		if err := connect(zone); err != nil {
			t.Fatalf("zone %s cannot reach mon.%s before the fault: %v", isolated, zone, err)
		}
	}

	// Cut zone c off, in both directions and on both networks.
	lease, err := fault.IsolateZone(ctx, cluster, isolated)
	cut := time.Now()
	if lease != nil {
		// Restore also when the test fails, and when only a part of the fault
		// was applied. The test's own context may have ended by then.
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := lease.Restore(cleanup); err != nil {
				t.Errorf("restore zone %s: %v", isolated, err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := connect("a"); err == nil {
		t.Fatalf("zone %s still reaches mon.a", isolated)
	}
	// The monitor and the OSD in zone c keep running. Only the network is gone.
	if err := connect(isolated); err != nil {
		t.Fatalf("mon.%s stopped answering in its own zone: %v", isolated, err)
	}
	if state, err := isolatedOSD.State(ctx); err != nil || !state.Running || state.Paused {
		t.Fatalf("osd.%d is not running: %+v %v", isolatedOSD.ID, state, err)
	}
	t.Logf("zone %s is cut off, its daemons are still running", isolated)

	// Ceph needs time to notice. Until it marks the OSD down, a write waits
	// for the unreachable copy. Measure that time here, so that a failure
	// further down is a failed write and not a slow detection.
	deadline := cut.Add(3 * time.Minute)
	for {
		quorum, quorumErr := observer.QuorumStatus(ctx)
		snapshot, pgErr := pool.PGs(ctx)
		slices.Sort(quorum.QuorumNames)
		var pg ceph.PGState
		for _, candidate := range snapshot.PGs {
			if candidate.PGID == placement.PGID {
				pg = candidate
			}
		}
		if quorumErr == nil && pgErr == nil && slices.Equal(quorum.QuorumNames, []string{"a", "b"}) &&
			strings.Contains(pg.State, "active") && strings.Contains(pg.State, "degraded") &&
			len(pg.Acting) == 2 && !slices.Contains(pg.Acting, isolatedOSD.ID) {
			t.Logf("after %v: monitors %v have quorum, PG %s is %s on OSDs %v",
				time.Since(cut).Round(time.Second), quorum.QuorumNames, pg.PGID, pg.State, pg.Acting)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Ceph did not take zone %s out of service: quorum %v (%v), PG %s on %v (%v)",
				isolated, quorum.QuorumNames, quorumErr, pg.State, pg.Acting, pgErr)
		}
		time.Sleep(time.Second)
	}

	// Write from the connected side while zone c is still cut off. The network
	// returns only further down, so a write that needs it fails here. The
	// client itself gives up after 20 seconds.
	start := time.Now()
	if _, err := command(majority, "client", "write", pool.Name, object, during); err != nil {
		t.Fatalf("write during the isolation: %v", err)
	}
	if got, err := command(majority, "client", "read", pool.Name, object); err != nil || got != during {
		t.Fatalf("read during the isolation: %q, want %q: %v", got, during, err)
	}
	// Stop the clock before the next check, which waits for a timeout.
	elapsed := time.Since(start)
	if err := connect("a"); err == nil {
		t.Fatalf("zone %s was connected again before the write ended", isolated)
	}
	t.Logf("zone b wrote and read %q in %v while zone %s was cut off", during, elapsed.Round(time.Millisecond), isolated)

	// Reconnect zone c and wait until all three copies are current again.
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForQuorum(ctx); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	// A new client in zone c sees the new value. Ceph normally reads from the
	// primary OSD, which can be in any zone, so this does not show that the
	// copy in zone c served the read.
	if got, err := command(minority, "client", "read", pool.Name, object); err != nil || got != during {
		t.Fatalf("zone %s reads %q after the isolation, want %q: %v", isolated, got, during, err)
	}
	t.Logf("zone %s reads %q after it rejoined", isolated, during)
}
