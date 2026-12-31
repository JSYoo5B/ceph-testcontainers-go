// Package zonecrash tests that a new worker can start while every daemon of
// one availability zone, including the active manager, is down.
package zonecrash

import (
	"bytes"
	"context"
	"encoding/json"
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

func TestReconnectAfterZoneCrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()

	// Start one cluster across zones a, b and c. Each zone has a monitor and
	// an OSD. The managers are in zones a and b: one is active, the other is
	// its standby.
	zones := ceph.ZoneConfig{}.WithZones("a", "b", "c").WithQuorumZone("a").
		WithHelperImage(fault.NetemHelperImage).
		WithMonitorZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "c", Zone: "c"}).
		WithManagerZones(ceph.DaemonZone{Name: "b", Zone: "b"})
	layout := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
		ceph.OSDConfig{Zone: "a", Host: "host-a"},
		ceph.OSDConfig{Zone: "b", Host: "host-b"},
		ceph.OSDConfig{Zone: "c", Host: "host-c"},
	).WithPoolDefaults(3, 2)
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
	source := "zonecrash/client"
	buildLog := &bytes.Buffer{}
	startClient := func(zone string) testcontainers.Container {
		t.Helper()
		buildLog.Reset()
		client, err := testcontainers.Run(ctx, "",
			testcontainers.WithDockerfile(testcontainers.FromDockerfile{
				Context: "..", Dockerfile: "client.Dockerfile",
				BuildArgs: map[string]*string{"CLIENT": &source},
				Repo:      "ceph-walkthrough-zonecrash", Tag: "latest", KeepImage: true,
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
			Argv: argv, Timeout: 2 * time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20,
		})
		if err != nil {
			return "", err
		}
		if result.ExitCode != 0 {
			return "", fmt.Errorf("%s: exit code %d: %s", argv[0], result.ExitCode, result.Stderr)
		}
		return string(result.Stdout), nil
	}

	// Zone c has no manager, so it survives whichever manager is active.
	// Start the client before the crash: the fault needs the members of the
	// zones to stay the same until it is restored.
	worker := startClient("c")
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
		Name: "jobs", Application: "rados", Replicas: 3, MinSize: 2, FailureDomain: "zone",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	// The first worker leaves a record and exits. Nothing of its session, such
	// as its copy of the cluster map, is left for the next one.
	if _, err := command(worker, "client", pool.Name, "write", "job-1", "queued"); err != nil {
		t.Fatal(err)
	}

	// Find the zone of the active manager and the daemons in it.
	managers, err := observer.ManagerStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := cluster.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var target ceph.Zone
	standbyZone := ""
	for _, zone := range topology.Zones {
		for _, member := range zone.Members {
			if member.Name == "mgr."+managers.ActiveName {
				target = zone
			}
			if len(managers.Standbys) == 1 && member.Name == "mgr."+managers.Standbys[0].Name {
				standbyZone = zone.Name
			}
		}
	}
	if target.Name == "" || standbyZone == "" || target.Name == standbyZone {
		t.Fatalf("active manager in zone %q, standby in zone %q", target.Name, standbyZone)
	}
	daemons := map[string]testcontainers.Container{}
	monitors, err := cluster.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, monitor := range monitors {
		daemons["mon."+monitor.DaemonName] = monitor
	}
	mgrs, err := cluster.Managers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, mgr := range mgrs {
		daemons["mgr."+mgr.DaemonName] = mgr
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, osd := range osds {
		daemons[fmt.Sprintf("osd.%d", osd.ID)] = osd
	}

	// Kill every daemon in that zone at once.
	t.Logf("crashing zone %s with the active manager mgr.%s", target.Name, managers.ActiveName)
	lease, err := fault.CrashZone(ctx, cluster, target.Name)
	crashed := time.Now()
	if lease != nil {
		// Restore also when the test fails, and when only a part of the fault
		// was applied. The test's own context may have ended by then.
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := lease.Restore(cleanup); err != nil {
				t.Errorf("restore zone %s: %v", target.Name, err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	// checkDaemons compares every daemon's process with what the test expects
	// and returns the names of those in the crashed zone.
	checkDaemons := func(targetRunning bool) []string {
		t.Helper()
		var inTarget []string
		for name, daemon := range daemons {
			state, err := daemon.State(ctx)
			if err != nil {
				t.Fatal(err)
			}
			hit := slices.ContainsFunc(target.Members, func(m ceph.ZoneEndpoint) bool { return m.Name == name })
			if hit {
				inTarget = append(inTarget, name)
			}
			if want := !hit || targetRunning; state.Running != want {
				t.Fatalf("%s running: %v, want %v", name, state.Running, want)
			}
		}
		slices.Sort(inTarget)
		return inTarget
	}
	stopped := checkDaemons(false)
	if len(stopped) != 3 {
		t.Fatalf("stopped %v, want a monitor, a manager and an OSD", stopped)
	}
	t.Logf("stopped: %s", strings.Join(stopped, ", "))

	// From here until the restoration, ask Ceph through the client in zone c.
	// The CLI behind methods such as observer.QuorumStatus may have been in
	// the crashed zone.
	survivors := slices.DeleteFunc([]string{"a", "b", "c"}, func(name string) bool { return name == target.Name })
	waitFor := func(what string, check func() (string, bool, error)) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Minute)
		for {
			seen, ok, err := check()
			if ok && err == nil {
				t.Logf("%v after the crash: %s", time.Since(crashed).Round(time.Second), seen)
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("no %s: %s: %v", what, seen, err)
			}
			time.Sleep(time.Second)
		}
	}
	// The monitors are first. Without a majority nobody can authenticate.
	waitFor("monitor majority", func() (string, bool, error) {
		var status struct {
			Quorum []string `json:"quorum_names"`
		}
		out, err := command(worker, "ceph", "--connect-timeout", "10", "quorum_status", "--format", "json")
		if err == nil {
			err = json.Unmarshal([]byte(out), &status)
		}
		slices.Sort(status.Quorum)
		return fmt.Sprintf("monitors %v have quorum", status.Quorum), slices.Equal(status.Quorum, survivors), err
	})

	// Start the replacement worker. It authenticates with the monitors and
	// then talks to the OSDs. No step needs the manager, so this does not wait
	// for the takeover below. The write waits until the PG has left the
	// stopped OSD behind.
	out, err := command(worker, "client", pool.Name, "read", "job-1", "write", "job-2", "done")
	if err != nil {
		t.Fatalf("new session during the outage: %v", err)
	}
	if want := "authenticated\nread job-1=queued\nwrote job-2\n"; out != want {
		t.Fatalf("new session during the outage: %q, want %q", out, want)
	}
	t.Logf("%v after the crash: new worker %s", time.Since(crashed).Round(time.Second), strings.Join(strings.Split(strings.TrimSpace(out), "\n"), ", "))

	// The manager takeover is a result of its own.
	waitFor("manager takeover", func() (string, bool, error) {
		var mgr struct {
			Active    string `json:"active_name"`
			Available bool   `json:"available"`
		}
		out, err := command(worker, "ceph", "--connect-timeout", "10", "mgr", "dump", "--format", "json")
		if err == nil {
			err = json.Unmarshal([]byte(out), &mgr)
		}
		return fmt.Sprintf("mgr.%s is active, available: %v", mgr.Active, mgr.Available),
			mgr.Available && mgr.Active != "" && mgr.Active != managers.ActiveName, err
	})
	checkDaemons(false) // the zone was down the whole time

	// Start the same containers again. They still have their data: this was a
	// loss of processes, not of disks.
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	checkDaemons(true)
	if err := observer.WaitForQuorum(ctx); err != nil {
		t.Fatal(err)
	}
	quorum, err := observer.QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(quorum.QuorumNames) != 3 {
		t.Fatalf("quorum %v after the restoration, want three monitors", quorum.QuorumNames)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	out, err = command(worker, "client", pool.Name, "read", "job-1", "read", "job-2")
	if err != nil {
		t.Fatal(err)
	}
	if want := "authenticated\nread job-1=queued\nread job-2=done\n"; out != want {
		t.Fatalf("new session after the restoration: %q, want %q", out, want)
	}
	t.Logf("zone %s is back: monitors %v have quorum and both records are intact", target.Name, quorum.QuorumNames)
}
