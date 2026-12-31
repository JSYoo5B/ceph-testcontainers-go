// Package stretch tests that a service can write while one data site of a Ceph
// stretch cluster is gone.
package stretch

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestWriteDuringSiteOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()

	// Start a stretch cluster. The data zones east and west have a monitor
	// and two OSD hosts each. The third monitor, c, breaks the tie from the
	// zone witness, which stores no data. The managers and the fixture's own
	// CLI are there too, so they survive the loss of either data zone.
	zones := ceph.ZoneConfig{}.WithZones("east", "west", "witness").WithQuorumZone("witness").
		WithHelperImage(fault.NetemHelperImage).
		WithMonitorZones(ceph.DaemonZone{Name: "a", Zone: "east"}, ceph.DaemonZone{Name: "b", Zone: "west"}).
		WithStretchMode("c")
	layout := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
		ceph.OSDConfig{Zone: "east", Host: "east-0"}, ceph.OSDConfig{Zone: "east", Host: "east-1"},
		ceph.OSDConfig{Zone: "west", Host: "west-0"}, ceph.OSDConfig{Zone: "west", Host: "west-1"},
	)
	cluster, err := ceph.Run(ctx, image, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(layout))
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
	source := "stretch/client"
	buildLog := &bytes.Buffer{}
	startClient := func(zone string) testcontainers.Container {
		t.Helper()
		buildLog.Reset()
		client, err := testcontainers.Run(ctx, "",
			testcontainers.WithDockerfile(testcontainers.FromDockerfile{
				Context: "..", Dockerfile: "client.Dockerfile",
				BuildArgs: map[string]*string{"CLIENT": &source},
				Repo:      "ceph-walkthrough-stretch", Tag: "latest", KeepImage: true,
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

	const survivor, lost = "east", "west"
	surviving, returning := startClient(survivor), startClient(lost)

	// The fixture's stretch rule keeps two copies in each data zone.
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "ledger", Application: "rados"})
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	// check compares the live stretch state and the pool with one stage of the
	// outage. min_size is the number of copies that Ceph requires for I/O.
	check := func(stage string, degraded bool, minSize int) {
		t.Helper()
		status, err := observer.StretchModeStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		state, err := pool.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !status.Enabled || status.Tiebreaker != "c" || status.Degraded != degraded || status.Recovering ||
			state.Size != 4 || state.MinSize != minSize {
			t.Fatalf("%s: %+v, pool size %d, min_size %d; want degraded %v, size 4, min_size %d",
				stage, status, state.Size, state.MinSize, degraded, minSize)
		}
		t.Logf("%s: degraded %v, pool size %d, min_size %d", stage, status.Degraded, state.Size, state.MinSize)
	}
	check("healthy", false, 2)

	// Show where the monitors are and that the object has two copies per site.
	topology, err := cluster.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, zone := range topology.Zones {
		var names []string
		for _, member := range zone.Members {
			names = append(names, member.Name)
		}
		t.Logf("zone %s: %v", zone.Name, names)
	}
	placement, err := pool.ObjectPlacement(ctx, "", "entry-1")
	if err != nil {
		t.Fatal(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	copies := map[string]int{}
	for _, id := range placement.Acting {
		for _, osd := range osds {
			if osd.ID == id {
				copies[osd.Placement().Zone]++
			}
		}
	}
	if len(copies) != 2 || copies[survivor] != 2 || copies[lost] != 2 {
		t.Fatalf("copies by zone: %v, want two in each data zone", copies)
	}

	if _, err := command(surviving, "client", "write", pool.Name, "entry-1", "opened"); err != nil {
		t.Fatal(err)
	}

	// Cut the site off. The witness and the other site still see each other.
	lease, err := fault.IsolateZone(ctx, cluster, lost)
	cut := time.Now()
	if lease != nil {
		// Restore also when the test fails, and when only a part of the fault
		// was applied. The test's own context may have ended by then.
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := lease.Restore(cleanup); err != nil {
				t.Errorf("restore zone %s: %v", lost, err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	// Two monitors out of three keep the quorum, but that alone does not allow
	// a write: the surviving site has two copies and Ceph still waits for the
	// other site. Only the degraded stretch mode goes on without it. A service
	// has to live through this interruption.
	if err := observer.WaitForStretchDegraded(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("Ceph gave up on zone %s after %v", lost, time.Since(cut).Round(time.Second))
	check("site lost", true, 1)

	// Read the old record and commit a new one while the site is still gone.
	// The network returns only further down, and the client gives up after 20
	// seconds, so a write that needs the lost site fails here.
	if got, err := command(surviving, "client", "read", pool.Name, "entry-1"); err != nil || got != "opened" {
		t.Fatalf("read during the outage: %q, want %q: %v", got, "opened", err)
	}
	if _, err := command(surviving, "client", "write", pool.Name, "entry-2", "paid"); err != nil {
		t.Fatalf("write during the outage: %v", err)
	}
	check("after the write", true, 1)
	t.Logf("zone %s read entry-1 and wrote entry-2 without zone %s", survivor, lost)

	// Reconnect the site. The end of the degraded mode and clean PGs are two
	// separate events: the first can come while copies are still catching up.
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForStretchHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	check("site returned", false, 2)
	for object, want := range map[string]string{"entry-1": "opened", "entry-2": "paid"} {
		if got, err := command(returning, "client", "read", pool.Name, object); err != nil || got != want {
			t.Fatalf("zone %s reads %s as %q, want %q: %v", lost, object, got, want, err)
		}
	}
	t.Logf("zone %s reads both records", lost)
}
