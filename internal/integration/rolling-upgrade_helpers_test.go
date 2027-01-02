package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// pairUpgrade is an upgradeRun from one release of a pair to the other.
type pairUpgrade struct {
	*upgradeRun
	from, to harness.PairRelease
	// services is the release of the one daemon of each service role, such as
	// mds and rgw, that the cluster runs beside the MONs, MGR and OSDs.
	services map[string]string
}

// layout is the checkpoint with mon, mgr and osd counts of the source
// and the destination release, in that order, and with the services.
func (u *pairUpgrade) layout(mon, mgr, osd [2]int) upgradeCheckpoint {
	v := upgradeCheckpoint{}
	for role, counts := range map[string][2]int{"mon": mon, "mgr": mgr, "osd": osd} {
		v[role] = map[string]int{}
		if counts[0] > 0 {
			v[role][u.from.Release] = counts[0]
		}
		if counts[1] > 0 {
			v[role][u.to.Release] = counts[1]
		}
	}
	for role, release := range u.services {
		v[role] = map[string]int{release: 1}
	}
	return v
}

// startUpgradeCluster runs the source cluster of the upgrade scenarios:
// three MONs on store volumes, one MGR and three OSDs on store volumes, a
// pool of three replicas, a toolkit client, and the "source" step. noout is
// set for the upgrade. A service that starts later runs the destination release,
// unless extra selects its image. A failed test leaves an archive of the cluster
// as it was, with the releases mixed.
func startUpgradeCluster(t *testing.T, ctx context.Context, from, to harness.PairRelease, host bool, retained *upgradeClient, extra ...testcontainers.ContainerCustomizer) *pairUpgrade {
	t.Helper()
	opts := []testcontainers.ContainerCustomizer{
		ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: from.Images.Essential, Client: from.Images.Client, CephFS: to.Images.CephFS, RGW: to.Images.RGW})),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithOSDCount(3).WithPoolDefaults(3, 2)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithVolume()),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
	}
	opts = append(opts, extra...)
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, err := ceph.Run(ctx, from.Images.Essential, opts...)
	if cluster != nil {
		if _, registerErr := finalize.TerminateOnCleanup(t, cluster, finalize.Config{Archive: true, Scenario: "rolling-upgrade", CleanupTimeout: 5 * time.Minute, Diagnostics: upgradeDiagnostics}); registerErr != nil {
			harness.TerminateOnCleanup(t, "the cluster", cluster)
			t.Fatal(registerErr)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	u := &pairUpgrade{upgradeRun: &upgradeRun{cluster: cluster}, from: from, to: to}
	if facts, err := ceph.FactsOf(cluster); err != nil || facts.CephVersion != from.Release || facts.UsesHostNetwork != host {
		t.Fatalf("cluster release %q host network %v, want %s and %v: %v", facts.CephVersion, facts.UsesHostNetwork, from.Release, host, err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: upgradePool, Application: "rados", Replicas: 3, MinSize: 2, PGNum: 16}); err != nil {
		t.Fatal(err)
	}
	u.client = harness.ToolkitContainer(t, cluster)
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	if retained != nil {
		retained.start(t, ctx, u.client)
		u.retained = retained.checkpoint
	}
	u.step(t, ctx, "source", u.layout([2]int{3, 0}, [2]int{1, 0}, [2]int{3, 0}))
	if _, err := cluster.Ceph(ctx, "osd", "set", "noout"); err != nil {
		t.Fatal(err)
	}
	return u
}

// upgradeDaemons upgrades the MONs, the MGR and the OSDs of a new cluster from
// one release to the other, with every check of
// TestRollingUpgradeSquidToTentacle. extra configures the source cluster.
func upgradeDaemons(t *testing.T, ctx context.Context, from, to harness.PairRelease, host bool, retained *upgradeClient, extra ...testcontainers.ContainerCustomizer) *ceph.Container {
	t.Helper()
	u := startUpgradeCluster(t, ctx, from, to, host, retained, extra...)
	defer u.logReceipt(t, host)
	u.upgrade(t, ctx)
	return u.cluster
}

func (u *pairUpgrade) logReceipt(t *testing.T, host bool) {
	t.Helper()
	t.Logf("ROLLING_UPGRADE_RECEIPT %s", mustMarshal(map[string]any{"from": u.from.Release, "to": u.to.Release, "host": host, "steps": u.steps}))
}

// upgrade moves the MONs, then the MGR, then the OSDs to the destination
// release and finishes the upgrade. The services keep their release.
func (u *pairUpgrade) upgrade(t *testing.T, ctx context.Context) {
	t.Helper()
	cluster, to := u.cluster, u.to
	identity := monmapMembers(t, ctx, cluster)

	// MONs: each one moves to a new container on the store and address
	// it keeps; the membership never changes.
	monitors, err := cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d monitors: %v", len(monitors), err)
	}
	for i, old := range monitors {
		replaced, err := old.Replace(ctx, ceph.DaemonOptions{}.WithImage(to.Images.Essential))
		if err != nil {
			t.Fatalf("replace mon.%s on %s: %v", old.DaemonName, to.Release, err)
		}
		if v, err := replaced.Version(ctx); err != nil || v != to.Release {
			t.Fatalf("mon.%s reports %q: %v", old.DaemonName, v, err)
		}
		u.step(t, ctx, "mon-replaced-"+old.DaemonName, u.layout([2]int{2 - i, i + 1}, [2]int{1, 0}, [2]int{3, 0}))
	}
	q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil || len(q.QuorumNames) != 3 {
		t.Fatalf("quorum after the MON upgrade %v: %v", q.QuorumNames, err)
	}
	// With every MON upgraded the monmap's minimum release follows.
	u.waitMinMonRelease(t, ctx)
	u.upgradeManager(t, ctx, [2]int{0, 3})

	// OSDs: detach each one and reopen its retained store from the destination.
	osds, err := cluster.OSDs(ctx)
	if err != nil || len(osds) != 3 {
		t.Fatalf("%d OSDs: %v", len(osds), err)
	}
	for i, osd := range osds {
		u.reopenOSD(t, ctx, osd, to)
		u.step(t, ctx, "osd-reopened-"+strconv.Itoa(osd.ID), u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{2 - i, i + 1}))
	}
	u.finishUpgrade(t, ctx, identity)
}

// upgradeManager adds a manager of the destination release and removes the old
// one, with the MONs at mon.
func (u *pairUpgrade) upgradeManager(t *testing.T, ctx context.Context, mon [2]int) {
	t.Helper()
	managers, err := u.cluster.Managers(ctx)
	if err != nil || len(managers) != 1 {
		t.Fatalf("%d managers: %v", len(managers), err)
	}
	mgr, err := u.cluster.AddManager(ctx, "u0", ceph.DaemonOptions{}.WithImage(u.to.Images.Essential))
	if err != nil {
		t.Fatalf("add %s mgr: %v", u.to.Release, err)
	}
	if v, err := mgr.Version(ctx); err != nil || v != u.to.Release {
		t.Fatalf("mgr.u0 reports %q: %v", v, err)
	}
	u.step(t, ctx, "mgr-added", u.layout(mon, [2]int{1, 1}, [2]int{3, 0}))
	if err := managers[0].Remove(ctx); err != nil {
		t.Fatalf("remove %s mgr: %v", u.from.Release, err)
	}
	u.step(t, ctx, "mgr-removed", u.layout(mon, [2]int{0, 1}, [2]int{3, 0}))
}

// reopenOSD detaches osd once the cluster is clean and reopens its retained
// store on release.
func (u *pairUpgrade) reopenOSD(t *testing.T, ctx context.Context, osd *ceph.OSDContainer, release harness.PairRelease) *ceph.OSDContainer {
	t.Helper()
	if err := harness.ObserveCluster(u.cluster).WaitForClean(ctx); err != nil {
		t.Fatalf("before osd.%d: %v", osd.ID, err)
	}
	return u.reopenOn(t, ctx, osd, release)
}

// reopenOn detaches osd, which may be down, and reopens its retained store
// on release.
func (u *pairUpgrade) reopenOn(t *testing.T, ctx context.Context, osd *ceph.OSDContainer, release harness.PairRelease) *ceph.OSDContainer {
	t.Helper()
	detached, err := osd.Detach(ctx)
	if err != nil {
		t.Fatalf("detach osd.%d: %v", osd.ID, err)
	}
	reopened, err := detached.Reopen(ctx, ceph.OSDOptions{}.WithImage(release.Images.Essential))
	if err != nil {
		t.Fatalf("reopen osd.%d on %s: %v", osd.ID, release.Release, err)
	}
	if v, err := reopened.Version(ctx); err != nil || v != release.Release {
		t.Fatalf("osd.%d reports %q, want %s: %v", osd.ID, v, release.Release, err)
	}
	return reopened
}

// finishUpgrade requires OSDs of the destination release from now on, unsets
// noout, waits for a clean cluster and checks the final layout, the unchanged
// monmap and the fixture's recorded release.
func (u *pairUpgrade) finishUpgrade(t *testing.T, ctx context.Context, identity string) {
	t.Helper()
	if _, err := u.cluster.Ceph(ctx, "osd", "require-osd-release", u.to.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := u.cluster.Ceph(ctx, "osd", "unset", "noout"); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(u.cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	dump, err := u.cluster.Ceph(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var osdMap struct {
		RequireOSDRelease string `json:"require_osd_release"`
	}
	if err := json.Unmarshal(dump, &osdMap); err != nil || osdMap.RequireOSDRelease != u.to.Name {
		t.Fatalf("require_osd_release %q: %v", osdMap.RequireOSDRelease, err)
	}
	u.step(t, ctx, "finished", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{0, 3}))
	if got := monmapMembers(t, ctx, u.cluster); got != identity {
		t.Fatalf("the upgrade changed the monmap:\n%s\n%s", identity, got)
	}
	if facts, err := ceph.FactsOf(u.cluster); err != nil || facts.CephVersion != u.from.Release {
		t.Fatalf("the fixture's recorded release changed to %q: %v", facts.CephVersion, err)
	}
}

// waitQuorum waits until exactly names are in quorum. The surviving MONs drop a
// stopped MON at their next election. A read can time out while they elect, on
// a bridge where that MON's address no longer answers.
func (u *pairUpgrade) waitQuorum(t *testing.T, ctx context.Context, names ...string) {
	t.Helper()
	bound, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := awaitUpgradeRead(bound, func(ctx context.Context) ([]string, error) {
		q, err := harness.ObserveCluster(u.cluster).QuorumStatus(ctx)
		return q.QuorumNames, err
	}, func(quorum []string) error {
		if !slices.Equal(quorum, names) {
			return fmt.Errorf("the quorum is not %v", names)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// monmapMembers is the part of the monmap an upgrade must not change: the FSID
// and every member's name and address vector, in rank order. The epoch is left
// out: the MONs commit a new monmap once all of them run the new release
// (min_mon_release).
func monmapMembers(t *testing.T, ctx context.Context, cluster *ceph.Container) string {
	t.Helper()
	_, members := monmapParts(t, ctx, cluster)
	return members
}

// waitMinMonRelease waits until the monmap requires the destination release,
// which the MONs commit after the last one joined on it.
func (u *pairUpgrade) waitMinMonRelease(t *testing.T, ctx context.Context) {
	t.Helper()
	bound, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if _, err := awaitUpgradeRead(bound, func(ctx context.Context) (string, error) {
		var dump struct {
			MinMonRelease string `json:"min_mon_release_name"`
		}
		raw, err := u.cluster.Ceph(ctx, "mon", "dump", "--format", "json")
		if err != nil {
			return "", err
		}
		err = json.Unmarshal(raw, &dump)
		return dump.MinMonRelease, err
	}, func(release string) error {
		if release != u.to.Name {
			return fmt.Errorf("min_mon_release_name is not %s", u.to.Name)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
