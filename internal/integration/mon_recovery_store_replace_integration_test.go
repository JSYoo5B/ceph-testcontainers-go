package integration_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// TestMonitorStoreReplace replaces every MON of a three-MON cluster, MON a
// included, on its retained store with the same image. Each replacement must
// keep the monmap exactly (epoch, members, address vectors), mount the same
// volume in a new container, rejoin the quorum, and leave every acknowledged
// object readable; new writes are acknowledged after each one. Removing a
// replaced MON then releases its store, confirmed by volume inspection: MON c
// added again gets a new volume, and the removed MON a is no longer listed.
// Before that, replacement on a one-MON cluster is refused without touching
// the MON, and a
// cluster without MON volume storage refuses Replace. On the host network the
// MON address includes its ports, which each replacement must keep.
func TestMonitorStoreReplace(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		if !t.Run(mode.Name, func(t *testing.T) { monitorStoreReplace(t, mode.Host) }) {
			return
		}
	}
}

func monitorStoreReplace(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	image, opts := harness.IntegrationImages(t)
	run := func(monitors int, volume bool) *ceph.Container {
		t.Helper()
		cfg := append(slices.Clone(opts), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(monitors).WithOSDCount(1).WithPoolDefaults(1, 1)),
			ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
		if volume {
			cfg = append(cfg, ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()))
		}
		if host {
			cfg = append(cfg, ceph.WithHostNetwork())
		}
		cluster, err := ceph.Run(ctx, image, cfg...)
		if cluster != nil {
			t.Cleanup(func() {
				cleanup, done := context.WithTimeout(context.Background(), 3*time.Minute)
				defer done()
				if err := cluster.Terminate(cleanup); err != nil {
					t.Error("MON store replace cleanup", err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		return cluster
	}

	// A single MON cannot be replaced: no quorum would remain.
	single := run(1, true)
	mons, err := single.Monitors(ctx)
	if err != nil || len(mons) != 1 {
		t.Fatalf("%d monitors: %v", len(mons), err)
	}
	before := mons[0].GetContainerID()
	if _, err := mons[0].Replace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "would leave 0 of 1 monitors in quorum") {
		t.Fatalf("only-MON admission: %v", err)
	}
	if state, err := mons[0].State(ctx); err != nil || !state.Running || mons[0].GetContainerID() != before {
		t.Fatalf("a refused replacement touched the MON: %+v %v", state, err)
	}
	if err := single.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	cluster := run(3, true)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: upgradePool, Application: "rados", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	u := &upgradeRun{cluster: cluster, client: harness.ToolkitContainer(t, cluster)}
	// The replacement keeps every daemon's release: the layout before is the
	// checkpoint of every later step.
	same := upgradeCheckpoint(u.versions(t, ctx))
	if len(same["mon"]) != 1 || len(same["mgr"]) != 1 || len(same["osd"]) != 1 {
		t.Fatalf("inventory before the replacements %v", same)
	}
	u.step(t, ctx, "before", same)
	identity := monmapIdentity(t, ctx, cluster)
	monitors, err := cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d monitors: %v", len(monitors), err)
	}
	receipt := []map[string]any{}
	defer func() { t.Logf("MON_STORE_REPLACE_RECEIPT %s", mustMarshal(receipt)) }()
	for _, old := range monitors {
		volume := monStoreMount(t, ctx, docker.Client, old)
		local, err := old.LocalStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		replaced, err := old.Replace(ctx)
		if err != nil {
			t.Fatalf("replace mon.%s: %v", old.DaemonName, err)
		}
		if replaced.GetContainerID() == old.GetContainerID() || replaced.DaemonName != old.DaemonName {
			t.Fatalf("mon.%s was not moved to a new container", old.DaemonName)
		}
		if _, err := old.LocalStatus(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("stale local status of mon.%s: %v", old.DaemonName, err)
		}
		currentLocal, err := replaced.LocalStatus(ctx)
		if err != nil || currentLocal.Name != local.Name || currentLocal.FSID != local.FSID || currentLocal.Generation == local.Generation || currentLocal.Generation == "" || currentLocal.MonMapEpoch != local.MonMapEpoch || !slices.Equal(currentLocal.Members, local.Members) {
			t.Fatalf("local status across replacement: %+v -> %+v, %v", local, currentLocal, err)
		}
		if got := monStoreMount(t, ctx, docker.Client, replaced); got != volume {
			t.Fatalf("mon.%s mounts %s after the replacement, not %s", old.DaemonName, got, volume)
		}
		if _, err := old.Replace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "this handle is stale") {
			t.Fatalf("stale mon.%s admission: %v", old.DaemonName, err)
		}
		if got := monmapIdentity(t, ctx, cluster); got != identity {
			t.Fatalf("mon.%s replacement changed the monmap:\n%s\n%s", old.DaemonName, identity, got)
		}
		u.step(t, ctx, "replaced-"+old.DaemonName, same)
		receipt = append(receipt, map[string]any{"mon": old.DaemonName, "volume": volume, "old": old.GetContainerID()[:12], "new": replaced.GetContainerID()[:12]})
	}
	q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := (expect.Monitors{QuorumSize: 3}).Evaluate(q); err != nil || !result.Matched {
		t.Fatalf("%v: %v", result, err)
	}
	t.Logf("MON_STORE_REPLACE_MONMAP host=%v %s", host, identity)

	// A replaced MON leaves for good with Remove: its store is released, and
	// the same name added again gets a new store.
	current := map[string]*ceph.MonitorContainer{}
	if monitors, err = cluster.Monitors(ctx); err != nil {
		t.Fatal(err)
	}
	for _, mon := range monitors {
		current[mon.DaemonName] = mon
	}
	oldC := monStoreMount(t, ctx, docker.Client, current["c"])
	if err := current["c"].Remove(ctx); err != nil {
		t.Fatal("remove the replaced mon.c:", err)
	}
	checkMonitorSurvivors(t, ctx, cluster, "a", "b")
	if _, err := docker.VolumeInspect(ctx, oldC, mobycl.VolumeInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("removed mon.c store %s remains or cannot be inspected: %v", oldC, err)
	}
	readded, err := cluster.AddMonitor(ctx, "c")
	if err != nil {
		t.Fatal("add mon.c again:", err)
	}
	if got := monStoreMount(t, ctx, docker.Client, readded); got == oldC {
		t.Fatalf("the re-added mon.c mounts the removed member's store %s", got)
	}
	oldA := monStoreMount(t, ctx, docker.Client, current["a"])
	if err := current["a"].Remove(ctx); err != nil {
		t.Fatal("remove the replaced mon.a:", err)
	}
	checkMonitorSurvivors(t, ctx, cluster, "b", "c")
	if _, err := docker.VolumeInspect(ctx, oldA, mobycl.VolumeInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("removed mon.a store %s remains or cannot be inspected: %v", oldA, err)
	}
	if monitors, err = cluster.Monitors(ctx); err != nil || len(monitors) != 2 || slices.ContainsFunc(monitors, func(m *ceph.MonitorContainer) bool { return m.DaemonName == "a" }) {
		t.Fatalf("monitors after removing the replaced a: %v %v", monitors, err)
	}
	u.step(t, ctx, "removed-and-readded", upgradeCheckpoint{"mon": map[string]int{onlyRelease(same["mon"]): 2}, "mgr": same["mgr"], "osd": same["osd"]})

	// Keep a quorum available so only storage admission can explain refusal.
	plain := run(3, false)
	mons, err = plain.Monitors(ctx)
	if err != nil || len(mons) != 3 {
		t.Fatalf("%d monitors: %v", len(mons), err)
	}
	if _, err := mons[0].Replace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "needs MonitorStorage.WithVolume") {
		t.Fatalf("storage admission: %v", err)
	}
}

// onlyRelease is the one release of a single-release role.
func onlyRelease(counts map[string]int) string {
	for release := range counts {
		return release
	}
	return ""
}

// Both replacement scenarios leave exactly two MONs. Check their own maps,
// independently of the control CLI, before another topology change.
func checkMonitorSurvivors(t *testing.T, ctx context.Context, cluster *ceph.Container, first, second string) {
	t.Helper()
	names := []string{first, second}
	observer := harness.ObserveCluster(cluster)
	q, err := observer.QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	matches := func(got []string) bool {
		return len(got) == 2 && slices.Contains(got, first) && slices.Contains(got, second)
	}
	if !matches(q.QuorumNames) || len(q.MonMap.Mons) != len(names) {
		t.Fatalf("after removal: monmap epoch=%d members=%v quorum=%v, want %v", q.MonMapEpoch, q.MonMap.Mons, q.QuorumNames, names)
	}
	for _, name := range names {
		mon := harness.MonitorHandle(t, ctx, cluster, name)
		topologyWaitLast(t, ctx, func(attempt context.Context) (bool, error) {
			local, err := mon.LocalStatus(attempt)
			if err != nil {
				return false, err
			}
			if local.FSID != q.MonMap.FSID || local.MonMapEpoch != q.MonMapEpoch || !matches(local.Members) || !matches(local.QuorumNames) {
				return false, fmt.Errorf("mon.%s epoch=%d members=%v quorum=%v, want epoch=%d survivors=%v", name, local.MonMapEpoch, local.Members, local.QuorumNames, q.MonMapEpoch, names)
			}
			t.Logf("mon.%s after removal: epoch=%d members=%v quorum=%v", name, local.MonMapEpoch, local.Members, local.QuorumNames)
			return true, nil
		})
	}
	addresses, err := observer.MonitorBootstrapAddresses(ctx)
	if err != nil {
		t.Fatal(err)
	}
	control, err := cluster.ControlContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	future, err := cluster.ConnectionConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := "mon host = " + addresses
	if monitorRollingBootstrap(monitorRollingFile(t, ctx, control, "/etc/ceph/ceph.conf")) != want || monitorRollingBootstrap(future.Conf) != want {
		t.Fatal("control or future client mon_host differs from the surviving quorum")
	}
}
