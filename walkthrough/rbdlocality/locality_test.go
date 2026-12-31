// Package rbdlocality tests which availability zone serves a read of an RBD
// image.
package rbdlocality

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestLocalizedRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()

	// Start one cluster across zones a and b, with one OSD in each.
	zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(fault.NetemHelperImage)
	layout := ceph.ClusterConfig{}.WithInitialOSDs(
		ceph.OSDConfig{Zone: "a", Host: "host-a"},
		ceph.OSDConfig{Zone: "b", Host: "host-b"},
	).WithPoolDefaults(2, 1)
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
	source := "rbdlocality/client"
	buildLog := &bytes.Buffer{}
	startClient := func(zone string) testcontainers.Container {
		t.Helper()
		buildLog.Reset()
		client, err := testcontainers.Run(ctx, "",
			testcontainers.WithDockerfile(testcontainers.FromDockerfile{
				Context: "..", Dockerfile: "client.Dockerfile",
				BuildArgs: map[string]*string{"CLIENT": &source},
				Repo:      "ceph-walkthrough-rbdlocality", Tag: "latest", KeepImage: true,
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

	// One copy in each zone. With a single PG, all objects of the pool have
	// the same primary OSD and the same replica.
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
		Name: "volumes", Application: "rbd", PGNum: 1, Replicas: 2, MinSize: 1, FailureDomain: "zone",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, pool.Name); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	// Put the client in the zone that does not have the primary OSD.
	placement, err := pool.ObjectPlacement(ctx, "", "any-object")
	if err != nil {
		t.Fatal(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var local, remote *ceph.OSDContainer
	for _, osd := range osds {
		if osd.ID == placement.ActingPrimary {
			remote = osd
		} else {
			local = osd
		}
	}
	if len(osds) != 2 || local == nil || remote == nil {
		t.Fatalf("primary osd.%d is not one of two OSDs", placement.ActingPrimary)
	}
	zone := local.Placement().Zone
	client := startClient(zone)

	// Create a volume with known bytes and look up the object that holds them.
	const volume, content = "disk", "the same bytes in both zones"
	if _, err := command(client, "client", "create", pool.Name, volume, content); err != nil {
		t.Fatal(err)
	}
	out, err := command(client, "rbd", "info", "--format", "json", pool.Name+"/"+volume)
	if err != nil {
		t.Fatal(err)
	}
	var info struct {
		Prefix string `json:"block_name_prefix"`
	}
	if err := json.Unmarshal([]byte(out), &info); err != nil || info.Prefix == "" {
		t.Fatalf("rbd info: %s: %v", out, err)
	}
	object := info.Prefix + ".0000000000000000"

	// A replica may serve an object only when it knows that the last write to
	// it is complete on every copy. It learns that from the next write to the
	// same PG, not from time passing. Without this write, the replica can
	// refuse the read and the client goes to the primary instead.
	if _, err := command(client, "rados", "-p", pool.Name, "create", "settle"); err != nil {
		t.Fatal(err)
	}
	place := func(name string) ceph.ObjectPlacement {
		t.Helper()
		p, err := pool.ObjectPlacement(ctx, "", name)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Acting) != 2 || p.ActingPrimary != remote.ID || !slices.Contains(p.Acting, local.ID) {
			t.Fatalf("%s is on OSDs %v with primary osd.%d, want primary osd.%d and replica osd.%d",
				name, p.Acting, p.ActingPrimary, remote.ID, local.ID)
		}
		return p
	}
	placement = place(object)
	if settled := place("settle"); settled.PGID != placement.PGID {
		t.Fatalf("the second write went to PG %s, not to %s", settled.PGID, placement.PGID)
	}
	t.Logf("client in zone %s; primary osd.%d in zone %s, replica osd.%d in zone %s",
		zone, remote.ID, remote.Placement().Zone, local.ID, local.Placement().Zone)

	// Delay what leaves the client's zone for the address of the remote OSD.
	// The zone's router does this, so it also delays what the local OSD sends
	// to that address. Traffic within the zone and to other addresses is not
	// affected.
	addresses, err := observer.DaemonAddresses(ctx)
	if err != nil {
		t.Fatal(err)
	}
	address := map[int]string{}
	for _, osd := range addresses.OSDs {
		for _, entry := range osd.Public {
			if entry.Type == "v2" {
				address[osd.ID] = entry.Addr
			}
		}
	}
	roundTrip := func(osd *ceph.OSDContainer) time.Duration {
		t.Helper()
		host, port, err := net.SplitHostPort(address[osd.ID])
		if err != nil {
			t.Fatal(err)
		}
		// The fastest of five TCP connections, in microseconds.
		out, err := command(client, "python3", "-c", `
import socket, sys, time
def connect():
    start = time.monotonic()
    socket.create_connection((sys.argv[1], int(sys.argv[2])), 5).close()
    return time.monotonic() - start
print(int(min(connect() for _ in range(5)) * 1e6))`, host, port)
		if err != nil {
			t.Fatal(err)
		}
		us, err := strconv.Atoi(strings.TrimSpace(out))
		if err != nil {
			t.Fatal(err)
		}
		return time.Duration(us) * time.Microsecond
	}
	const delay = 100 * time.Millisecond
	if near, far := roundTrip(local), roundTrip(remote); near >= delay/2 || far >= delay/2 {
		t.Fatalf("round trips before the delay: %v local, %v remote", near, far)
	}
	topology, err := cluster.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	profile := fault.NetworkProfile{HelperImage: fault.NetemHelperImage, Plane: ceph.PublicNetworkPlane, Delay: delay}
	for _, z := range topology.Zones {
		for _, member := range z.Members {
			if member.Name == fmt.Sprintf("osd.%d", remote.ID) {
				profile.Peer = member.PublicAddress
			}
		}
	}
	if !profile.Peer.IsValid() {
		t.Fatalf("osd.%d is in no zone", remote.ID)
	}
	lease, err := fault.ApplyZoneProfile(ctx, cluster, zone, profile)
	if lease != nil {
		// Restore also when the test fails, and when only a part of the fault
		// was applied. The test's own context may have ended by then.
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := lease.Restore(cleanup); err != nil {
				t.Errorf("restore zone %s: %v", zone, err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	near, far := roundTrip(local), roundTrip(remote)
	if near >= delay/2 || far < delay {
		t.Fatalf("round trips with the delay: %v local, %v remote, want only the remote one above %v", near, far, delay)
	}
	t.Logf("round trip: %v to the local OSD, %v to the remote OSD", near, far)

	// Both paths return the same bytes, and a slow read can have many reasons.
	// Let the OSDs log their replies: a successful reply that names the data
	// object shows which OSD served it.
	for _, osd := range osds {
		handle, err := override.SetDebugLevel(ctx, cluster, override.DebugLevelSetting{
			Daemon: fmt.Sprintf("osd.%d", osd.ID), Name: "debug_ms", Level: "1/1"})
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := handle.Restore(cleanup); err != nil {
				t.Errorf("restore the log level of osd.%d: %v", osd.ID, err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	reply := regexp.MustCompile(`osd_op_reply\(\d+ ` + regexp.QuoteMeta(object) + ` \[(?:sparse-)?read .*\] .* = 0\)`)
	replies := func(osd *ceph.OSDContainer) int {
		t.Helper()
		logs, err := osd.Logs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = logs.Close() }()
		data, err := io.ReadAll(logs)
		if err != nil {
			t.Fatal(err)
		}
		return len(reply.FindAll(data, -1))
	}

	for _, read := range []struct {
		policy string
		server *ceph.OSDContainer
	}{
		{"default", remote}, // the control: always the primary
		{"localize", local},
	} {
		before := map[int]int{local.ID: replies(local), remote.ID: replies(remote)}
		start := time.Now()
		got, err := command(client, "client", "read", pool.Name, volume, strconv.Itoa(len(content)), read.policy, zone)
		if err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		if got != content {
			t.Fatalf("policy %s read %q, want %q", read.policy, got, content)
		}
		// The log can arrive a moment later than the reply itself.
		var served []int
		for deadline := time.Now().Add(20 * time.Second); len(served) == 0; time.Sleep(time.Second) {
			for _, osd := range osds {
				if replies(osd) > before[osd.ID] {
					served = append(served, osd.ID)
				}
			}
			if len(served) == 0 && time.Now().After(deadline) {
				t.Fatalf("policy %s: no OSD logged a reply for %s, so the server is unknown", read.policy, object)
			}
		}
		if !slices.Equal(served, []int{read.server.ID}) {
			t.Fatalf("policy %s was served by OSDs %v, want osd.%d", read.policy, served, read.server.ID)
		}
		t.Logf("policy %-8s: osd.%d in zone %s served the read (%v in all)",
			read.policy, read.server.ID, read.server.Placement().Zone, elapsed.Round(time.Millisecond))
	}

	// The comparison holds only if both reads found the same placement.
	if after := place(object); after.PGID != placement.PGID || !slices.Equal(after.Acting, placement.Acting) {
		t.Fatalf("the object moved from %v to %v during the reads", placement.Acting, after.Acting)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
}
