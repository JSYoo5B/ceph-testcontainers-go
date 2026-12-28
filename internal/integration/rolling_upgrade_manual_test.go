package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

// The pair of the detailed scenarios (interruptions, key rotation, the retained
// client and services): Squid to Tentacle. Downgrade is not attempted.
// The references are complete constants, so that CI's test image preparation
// finds and pulls them; the scenarios check the release that each daemon
// reports, not which build a tag names.
const (
	upgradeFrom = "19.2.5"
	upgradeTo   = "20.2.4"

	upgradeFromEssential = "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-19.2.5"
	upgradeFromClient    = "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-19.2.5"
	upgradeToCephFS      = "ghcr.io/jsyoo5b/ceph-testcontainers-cephfs:official-20.2.4"
	upgradeToRGW         = "ghcr.io/jsyoo5b/ceph-testcontainers-rgw:official-20.2.4"
	upgradeToEssential   = "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-20.2.4"
	upgradeToClient      = "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-20.2.4"
)

// upgradePair is a source and a destination release with their role images.
type upgradePair struct {
	from, to string
	// name is the destination's release name, which min_mon_release and
	// require_osd_release end at.
	name                                   string
	fromEssential, fromClient, toEssential string
	// cephFS and rgw are the service images of the cluster, empty for a pair
	// whose scenario starts no service.
	cephFS, rgw string
}

var (
	squidToTentacle = upgradePair{from: upgradeFrom, to: upgradeTo, name: "tentacle", fromEssential: upgradeFromEssential,
		fromClient: upgradeFromClient, toEssential: upgradeToEssential, cephFS: upgradeToCephFS, rgw: upgradeToRGW}
	// Two releases apart, the widest gap Ceph accepts.
	squidToUmbrella = upgradePair{from: "19.2.8", to: "21.2.2", name: "umbrella",
		fromEssential: "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-19.2.8",
		fromClient:    "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-19.2.8",
		toEssential:   "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-21.2.2"}
	// Within one release line, across 20.2.4, the first Tentacle patch with
	// aes256k keys.
	tentaclePatch = upgradePair{from: "20.2.3", to: "20.2.6", name: "tentacle",
		fromEssential: "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-20.2.3",
		fromClient:    "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-20.2.3",
		toEssential:   "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-20.2.6"}
	// The source of the refused upgrade and the furthest release it can reach.
	reefToTentacle = upgradePair{from: "18.2.8", to: "20.2.6", name: "tentacle",
		fromEssential: "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-18.2.8",
		fromClient:    "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-18.2.8",
		toEssential:   "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-20.2.6"}
)

// refusedUpgradeEssential is three releases from Reef.
const refusedUpgradeEssential = "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-21.2.2"

// layout is the checkpoint with mon, mgr and osd counts of the source
// and the destination release, in that order.
func (p upgradePair) layout(mon, mgr, osd [2]int) upgradeCheckpoint {
	v := upgradeCheckpoint{}
	for role, counts := range map[string][2]int{"mon": mon, "mgr": mgr, "osd": osd} {
		v[role] = map[string]int{}
		if counts[0] > 0 {
			v[role][p.from] = counts[0]
		}
		if counts[1] > 0 {
			v[role][p.to] = counts[1]
		}
	}
	return v
}

// pairUpgrade is an upgradeRun between the two releases of a pair.
type pairUpgrade struct {
	*upgradeRun
	upgradePair
}

// startUpgradeCluster runs the source cluster of the upgrade scenarios:
// three MONs on store volumes, one MGR and three OSDs on store volumes, a
// pool of three replicas, a toolkit client, and the "source" step. noout is
// set for the upgrade.
func startUpgradeCluster(t *testing.T, ctx context.Context, pair upgradePair, host bool, retained *upgradeClient) *pairUpgrade {
	t.Helper()
	opts := []testcontainers.ContainerCustomizer{
		ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: pair.fromEssential, Client: pair.fromClient, CephFS: pair.cephFS, RGW: pair.rgw})),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithOSDCount(3).WithPoolDefaults(3, 2)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithVolume()),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
	}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, err := ceph.Run(ctx, pair.fromEssential, opts...)
	if cluster != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 5*time.Minute)
			defer done()
			if err := cluster.Terminate(cleanup); err != nil {
				t.Error("rolling upgrade cluster cleanup", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	u := &pairUpgrade{upgradeRun: &upgradeRun{cluster: cluster}, upgradePair: pair}
	if facts, err := ceph.FactsOf(cluster); err != nil || facts.CephVersion != pair.from || facts.UsesHostNetwork != host {
		t.Fatalf("cluster release %q host network %v, want %s and %v: %v", facts.CephVersion, facts.UsesHostNetwork, pair.from, host, err)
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

// TestRollingUpgradeSquidToTentacle upgrades a running Squid cluster to
// Tentacle one daemon at a time, in the upstream order: MONs, then MGRs, then
// OSDs, then require-osd-release. Every MON keeps its store in a cluster-owned
// volume and is replaced in place: MonitorContainer.Replace starts a Tentacle
// container on the same store and address, so the quorum goes through
// mixed-version states with an unchanged monmap. On the host network that
// address includes the MON's ports, which the replacement holds from the
// removal of the old container until the start of the new one. The MGR holds
// no store and is replaced by membership: a Tentacle manager is added before
// the Squid one is removed. OSDs are upgraded in place: each one is detached
// and its retained store reopened from the Tentacle image, so the
// Squid-written store is opened by the new release. After every step all
// acknowledged writes read back and a new batch is acknowledged, and
// `ceph versions` must show exactly the expected per-role layout.
//
// The fixture's Ceph CLI and client toolkit stay on the Squid images
// throughout; command forms are those of the source release. Health is
// recorded, not required: Tentacle MONs report the AUTH_INSECURE_* checks for
// the keys Squid created, and the fixture rotates none of them.
func TestRollingUpgradeSquidToTentacle(t *testing.T) {
	testgate.Manual(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		if !t.Run(mode.Name, func(t *testing.T) { rollingUpgrade(t, mode.Host) }) {
			return
		}
	}
}

func rollingUpgrade(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	retained := &upgradeClient{}
	upgradeDaemons(t, ctx, squidToTentacle, host, retained)
	if retained.seq != 10 {
		t.Fatalf("retained client completed %d of 10 checkpoints", retained.seq)
	}
}

// upgradeDaemons upgrades the MONs, the MGR and the OSDs of a new cluster of
// pair's source release to its destination, with every check of
// TestRollingUpgradeSquidToTentacle.
func upgradeDaemons(t *testing.T, ctx context.Context, pair upgradePair, host bool, retained *upgradeClient) *ceph.Container {
	to := pair.toEssential
	u := startUpgradeCluster(t, ctx, pair, host, retained)
	cluster := u.cluster
	defer func() {
		t.Logf("ROLLING_UPGRADE_RECEIPT %s", mustMarshal(map[string]any{"from": pair.from, "to": pair.to, "host": host, "steps": u.steps}))
	}()
	identity := monmapMembers(t, ctx, cluster)

	// MONs: each one moves to a new container on the store and address
	// it keeps; the membership never changes.
	monitors, err := cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d monitors: %v", len(monitors), err)
	}
	for i, old := range monitors {
		replaced, err := old.Replace(ctx, ceph.DaemonOptions{}.WithImage(to))
		if err != nil {
			t.Fatalf("replace mon.%s on %s: %v", old.DaemonName, pair.to, err)
		}
		if v, err := replaced.Version(ctx); err != nil || v != pair.to {
			t.Fatalf("mon.%s reports %q: %v", old.DaemonName, v, err)
		}
		u.step(t, ctx, "mon-replaced-"+old.DaemonName, u.layout([2]int{2 - i, i + 1}, [2]int{1, 0}, [2]int{3, 0}))
	}
	q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil || len(q.QuorumNames) != 3 {
		t.Fatalf("quorum after the MON upgrade %v: %v", q.QuorumNames, err)
	}
	// With every MON upgraded the monmap's minimum release follows.
	if release := u.minMonRelease(t, ctx); release != u.name {
		t.Fatalf("min_mon_release_name %q after the MON upgrade", release)
	}
	u.upgradeManager(t, ctx, to, [2]int{0, 3})

	// OSDs: detach each one and reopen its retained store from the destination.
	osds, err := cluster.OSDs(ctx)
	if err != nil || len(osds) != 3 {
		t.Fatalf("%d OSDs: %v", len(osds), err)
	}
	for i, osd := range osds {
		u.reopenOSD(t, ctx, osd, to, pair.to)
		u.step(t, ctx, "osd-reopened-"+strconv.Itoa(osd.ID), u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{2 - i, i + 1}))
	}
	u.finishUpgrade(t, ctx, identity)
	return cluster
}

// TestRollingUpgradeSquidToUmbrella upgrades across two releases, the widest gap
// Ceph accepts, in the order and with the checks of
// TestRollingUpgradeSquidToTentacle. The cluster never runs Tentacle.
func TestRollingUpgradeSquidToUmbrella(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	upgradeDaemons(t, ctx, squidToUmbrella, false, nil)
}

// TestRollingUpgradeTentaclePatch upgrades within one release line. The release
// names stay "tentacle" throughout, so the evidence is the exact version that
// each daemon reports.
func TestRollingUpgradeTentaclePatch(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	upgradeDaemons(t, ctx, tentaclePatch, false, nil)
}

// TestRollingUpgradeRefusesThreeReleases replaces one MON of a Reef cluster with
// Umbrella, one release more than Ceph accepts. The new MON must refuse the
// store for that reason, which its log states, and Replace must return the
// error with a handle. The other two MONs keep serving on the unchanged monmap,
// and the refused store stays usable: Replace on that handle with Tentacle, two
// releases from Reef, rejoins the MON on the same volume and address.
func TestRollingUpgradeRefusesThreeReleases(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := docker.Close(); err != nil {
			t.Error("close Docker client", err)
		}
	})
	u := startUpgradeCluster(t, ctx, reefToTentacle, false, nil)
	identity := monmapMembers(t, ctx, u.cluster)
	monitors, err := u.cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d monitors: %v", len(monitors), err)
	}
	old := monitors[1]
	volume := monStoreMount(t, ctx, docker.Client, old)

	refused, err := old.Replace(ctx, ceph.DaemonOptions{}.WithImage(refusedUpgradeEssential))
	if err == nil {
		t.Fatalf("mon.%s started three releases ahead of its store", old.DaemonName)
	}
	if refused == nil || refused.GetContainerID() == "" || refused.GetContainerID() == old.GetContainerID() {
		t.Fatalf("the refused replacement returned no new handle: %v", err)
	}
	t.Logf("refused mon.%s replacement: %v", old.DaemonName, err)
	state, err := refused.State(ctx)
	if err != nil || state.Running {
		t.Fatalf("the refused MON is still running: %+v, %v", state, err)
	}
	lines := harness.ContainerLogLines(t, ctx, refused.Container)
	at := slices.IndexFunc(lines, func(line string) bool {
		return strings.Contains(line, "you can only upgrade 2 releases at a time")
	})
	if at < 0 {
		t.Fatalf("the MON exited with %d, but not for the version gap:\n%s", state.ExitCode, strings.Join(lines[max(0, len(lines)-20):], "\n"))
	}
	t.Logf("REFUSED_UPGRADE_RECEIPT %s", mustMarshal(map[string]any{"from": u.from, "to": "21.2.2", "exit_code": state.ExitCode, "log": lines[at]}))

	u.waitQuorum(t, ctx, "a", "c")
	if got := monmapMembers(t, ctx, u.cluster); got != identity {
		t.Fatalf("the refused replacement changed the monmap:\n%s\n%s", identity, got)
	}
	u.write(t, ctx, "mon-refused", nil)

	recovered, err := refused.Replace(ctx, ceph.DaemonOptions{}.WithImage(u.toEssential))
	if err != nil {
		t.Fatalf("replace the refused MON on %s: %v", u.to, err)
	}
	if v, err := recovered.Version(ctx); err != nil || v != u.to {
		t.Fatalf("mon.%s reports %q: %v", recovered.DaemonName, v, err)
	}
	if got := monStoreMount(t, ctx, docker.Client, recovered); got != volume {
		t.Fatalf("mon.%s store volume %s, was %s", recovered.DaemonName, got, volume)
	}
	u.waitQuorum(t, ctx, "a", "b", "c")
	if got := monmapMembers(t, ctx, u.cluster); got != identity {
		t.Fatalf("the recovery changed the monmap:\n%s\n%s", identity, got)
	}
	u.step(t, ctx, "mon-recovered", u.layout([2]int{2, 1}, [2]int{1, 0}, [2]int{3, 0}))
}

// TestRollingUpgradeResumesAfterInterruptions upgrades the same Squid cluster
// to Tentacle with the upgrade stopped part-way in each daemon phase, and then
// resumed forward to the end. Two kinds of stop are exercised:
//
//   - A step that fails half-done: the next container of a MON, and of an OSD,
//     is started from an image that has no ceph-mon or ceph-osd (the Tentacle
//     client role image). The old container is already gone, so the daemon is
//     down with its store retained. The cluster keeps serving in the mixed
//     state: the MON quorum is the other two, and the OSD's placement groups
//     have the other two replicas. The step is then resumed from the handle the
//     failed call returned, on the Tentacle image, and the store must be the
//     one the daemon had: the monmap members and addresses are unchanged and
//     every acknowledged write
//     reads back.
//   - A daemon of the old release restarted inside the mixed interval: a Squid
//     MON joins a quorum led by Tentacle, and a Squid OSD reopens its store
//     while the MONs and MGR run Tentacle.
//
// Rollback is not exercised: a Tentacle store is never reopened by Squid.
func TestRollingUpgradeResumesAfterInterruptions(t *testing.T) {
	testgate.Manual(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		if !t.Run(mode.Name, func(t *testing.T) { interruptedUpgrade(t, mode.Host) }) {
			return
		}
	}
}

func interruptedUpgrade(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	from, to, toClient := upgradeFromEssential, upgradeToEssential, upgradeToClient
	u := startUpgradeCluster(t, ctx, squidToTentacle, host, nil)
	cluster := u.cluster
	defer func() {
		t.Logf("INTERRUPTED_UPGRADE_RECEIPT %s", mustMarshal(map[string]any{"from": upgradeFrom, "to": upgradeTo, "host": host, "steps": u.steps}))
	}()
	identity := monmapMembers(t, ctx, cluster)
	monitors, err := cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d monitors: %v", len(monitors), err)
	}
	mon := map[string]*ceph.MonitorContainer{}
	for _, m := range monitors {
		mon[m.DaemonName] = m
	}
	replace := func(name, image, release string) {
		t.Helper()
		next, err := mon[name].Replace(ctx, ceph.DaemonOptions{}.WithImage(image))
		if err != nil {
			t.Fatalf("replace mon.%s: %v", name, err)
		}
		if v, err := next.Version(ctx); err != nil || v != release {
			t.Fatalf("mon.%s reports %q, want %s: %v", name, v, release, err)
		}
		if got := monmapMembers(t, ctx, cluster); got != identity {
			t.Fatalf("mon.%s replacement changed the monmap:\n%s\n%s", name, identity, got)
		}
		mon[name] = next
	}

	replace("a", to, upgradeTo)
	u.step(t, ctx, "mon-a-tentacle", u.layout([2]int{2, 1}, [2]int{1, 0}, [2]int{3, 0}))
	// A Squid MON restarted while a Tentacle MON is in the quorum.
	replace("c", from, upgradeFrom)
	u.step(t, ctx, "mon-c-restarted-on-squid", u.layout([2]int{2, 1}, [2]int{1, 0}, [2]int{3, 0}))

	// The MON phase stops half-done: mon.b's next container cannot run a MON.
	failed, err := mon["b"].Replace(ctx, ceph.DaemonOptions{}.WithImage(toClient))
	if err == nil {
		t.Fatal("mon.b started from an image without ceph-mon")
	}
	if failed == nil || failed.GetContainerID() == "" || failed.GetContainerID() == mon["b"].GetContainerID() {
		t.Fatalf("the interrupted replacement returned no new handle to resume from: %v", err)
	}
	t.Logf("interrupted mon.b replacement: %v", err)
	mon["b"] = failed
	u.waitQuorum(t, ctx, "a", "c")
	if got := monmapMembers(t, ctx, cluster); got != identity {
		t.Fatalf("the interrupted replacement changed the monmap:\n%s\n%s", identity, got)
	}
	u.write(t, ctx, "mon-b-interrupted", nil)

	// Resume forward: mon.b on Tentacle from the handle of the failed step.
	replace("b", to, upgradeTo)
	u.step(t, ctx, "mon-b-resumed", u.layout([2]int{1, 2}, [2]int{1, 0}, [2]int{3, 0}))
	replace("c", to, upgradeTo)
	u.step(t, ctx, "mon-c-tentacle", u.layout([2]int{0, 3}, [2]int{1, 0}, [2]int{3, 0}))
	if release := u.minMonRelease(t, ctx); release != u.name {
		t.Fatalf("min_mon_release_name %q after the MON upgrade", release)
	}
	u.upgradeManager(t, ctx, to, [2]int{0, 3})

	osds, err := cluster.OSDs(ctx)
	if err != nil || len(osds) != 3 {
		t.Fatalf("%d OSDs: %v", len(osds), err)
	}
	// A Squid OSD reopened under Tentacle MONs and MGR.
	osds[2] = u.reopenOSD(t, ctx, osds[2], from, upgradeFrom)
	u.step(t, ctx, "osd-2-restarted-on-squid", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{3, 0}))
	osds[0] = u.reopenOSD(t, ctx, osds[0], to, upgradeTo)
	u.step(t, ctx, "osd-0-tentacle", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{2, 1}))

	// The OSD phase stops half-done: osd.1's next container cannot run an OSD.
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal("before osd.1:", err)
	}
	detached, err := osds[1].Detach(ctx)
	if err != nil {
		t.Fatal("detach osd.1:", err)
	}
	broken, err := detached.Reopen(ctx, ceph.OSDOptions{}.WithImage(toClient))
	if err == nil {
		t.Fatal("osd.1 started from an image without ceph-osd")
	}
	if broken == nil || broken.GetContainerID() == "" {
		t.Fatalf("the interrupted reopen returned no handle to resume from: %v", err)
	}
	t.Logf("interrupted osd.1 reopen: %v", err)
	u.write(t, ctx, "osd-1-interrupted", nil)

	// Resume forward: detach the failed container and reopen the store on
	// Tentacle.
	osds[1] = u.reopenOn(t, ctx, broken, to, upgradeTo)
	u.step(t, ctx, "osd-1-resumed", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{1, 2}))
	osds[2] = u.reopenOSD(t, ctx, osds[2], to, upgradeTo)
	u.step(t, ctx, "osd-2-tentacle", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{0, 3}))
	u.finishUpgrade(t, ctx, identity)
}

// upgradeManager adds a manager of the destination release and removes the old
// one, with the MONs at mon.
func (u *pairUpgrade) upgradeManager(t *testing.T, ctx context.Context, to string, mon [2]int) {
	t.Helper()
	managers, err := u.cluster.Managers(ctx)
	if err != nil || len(managers) != 1 {
		t.Fatalf("%d managers: %v", len(managers), err)
	}
	mgr, err := u.cluster.AddManager(ctx, "u0", ceph.DaemonOptions{}.WithImage(to))
	if err != nil {
		t.Fatalf("add %s mgr: %v", u.to, err)
	}
	if v, err := mgr.Version(ctx); err != nil || v != u.to {
		t.Fatalf("mgr.u0 reports %q: %v", v, err)
	}
	u.step(t, ctx, "mgr-added", u.layout(mon, [2]int{1, 1}, [2]int{3, 0}))
	if err := managers[0].Remove(ctx); err != nil {
		t.Fatalf("remove %s mgr: %v", u.from, err)
	}
	u.step(t, ctx, "mgr-removed", u.layout(mon, [2]int{0, 1}, [2]int{3, 0}))
}

// reopenOSD detaches osd once the cluster is clean and reopens its retained
// store from image, which must report release.
func (u *pairUpgrade) reopenOSD(t *testing.T, ctx context.Context, osd *ceph.OSDContainer, image, release string) *ceph.OSDContainer {
	t.Helper()
	if err := harness.ObserveCluster(u.cluster).WaitForClean(ctx); err != nil {
		t.Fatalf("before osd.%d: %v", osd.ID, err)
	}
	return u.reopenOn(t, ctx, osd, image, release)
}

// reopenOn detaches osd, which may be down, and reopens its retained store
// from image, which must report release.
func (u *pairUpgrade) reopenOn(t *testing.T, ctx context.Context, osd *ceph.OSDContainer, image, release string) *ceph.OSDContainer {
	t.Helper()
	detached, err := osd.Detach(ctx)
	if err != nil {
		t.Fatalf("detach osd.%d: %v", osd.ID, err)
	}
	reopened, err := detached.Reopen(ctx, ceph.OSDOptions{}.WithImage(image))
	if err != nil {
		t.Fatalf("reopen osd.%d on %s: %v", osd.ID, release, err)
	}
	if v, err := reopened.Version(ctx); err != nil || v != release {
		t.Fatalf("osd.%d reports %q, want %s: %v", osd.ID, v, release, err)
	}
	return reopened
}

// finishUpgrade requires OSDs of the destination release from now on, unsets noout, waits for a
// clean cluster and checks the final layout, the unchanged monmap and the
// fixture's recorded release.
func (u *pairUpgrade) finishUpgrade(t *testing.T, ctx context.Context, identity string) {
	t.Helper()
	if _, err := u.cluster.Ceph(ctx, "osd", "require-osd-release", u.name); err != nil {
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
	if err := json.Unmarshal(dump, &osdMap); err != nil || osdMap.RequireOSDRelease != u.name {
		t.Fatalf("require_osd_release %q: %v", osdMap.RequireOSDRelease, err)
	}
	u.step(t, ctx, "finished", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{0, 3}))
	if got := monmapMembers(t, ctx, u.cluster); got != identity {
		t.Fatalf("the upgrade changed the monmap:\n%s\n%s", identity, got)
	}
	if facts, err := ceph.FactsOf(u.cluster); err != nil || facts.CephVersion != u.from {
		t.Fatalf("the fixture's recorded release changed to %q: %v", facts.CephVersion, err)
	}
}

// waitQuorum waits until exactly names are in quorum. The surviving MONs drop a
// stopped MON at their next election. A read can time out while they elect, on
// a bridge where that MON's address no longer answers, so a failed read is
// retried within the bound.
func (u *pairUpgrade) waitQuorum(t *testing.T, ctx context.Context, names ...string) {
	t.Helper()
	var quorum []string
	var err error
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(3 * time.Second) {
		var q ceph.QuorumStatus
		q, err = harness.ObserveCluster(u.cluster).QuorumStatus(ctx)
		quorum = q.QuorumNames
		if (err == nil && slices.Equal(quorum, names)) || time.Now().After(deadline) {
			break
		}
	}
	if err != nil || !slices.Equal(quorum, names) {
		t.Fatalf("quorum %v, want %v: %v", quorum, names, err)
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

// minMonRelease is the monmap's min_mon_release_name, polled briefly because
// the MONs commit it after the last one joined on the new release.
func (u *pairUpgrade) minMonRelease(t *testing.T, ctx context.Context) string {
	t.Helper()
	var dump struct {
		MinMonRelease string `json:"min_mon_release_name"`
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(3 * time.Second) {
		raw, err := u.cluster.Ceph(ctx, "mon", "dump", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &dump); err != nil {
			t.Fatal(err)
		}
		if dump.MinMonRelease == u.name || time.Now().After(deadline) {
			return dump.MinMonRelease
		}
	}
}

func TestRollingUpgradeAdminKeyring(t *testing.T) {
	testgate.Manual(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
			defer cancel()
			cluster := upgradeDaemons(t, ctx, squidToTentacle, mode.Host, nil)
			migrateServiceKeys(t, ctx, cluster)
			mons, err := cluster.Monitors(ctx)
			if err != nil {
				t.Fatal(err)
			}
			old, err := cluster.ConnectionConfig(ctx)
			if err != nil {
				t.Fatal(err)
			}
			code, out, err := harness.SessionExec(ctx, mons[0], "ceph", "auth", "rotate", "--key-type=aes256k", "client.admin")
			if err != nil || code != 0 {
				t.Fatal("rotate client.admin failed")
			}
			entry := []byte(out)
			if cephxKeyType(t, entry, "client.admin") != ceph.CipherAES256K {
				t.Fatal("expected aes256k admin")
			}
			images := ceph.ImageSet{Essential: upgradeToEssential, Client: upgradeToClient}
			docker, err := testcontainers.NewDockerClientWithOpts(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := docker.Close(); err != nil {
					t.Error("close Docker client", err)
				}
			}()
			info, err := mons[0].Inspect(ctx)
			if err != nil || info.Config == nil {
				t.Fatal("cannot inspect monitor")
			}
			owner := info.Config.Labels[clusterutil.OwnerLabel]
			if owner == "" {
				t.Fatal("missing cluster ownership label")
			}
			before, next := adminValue(t, old.Keyring), adminValue(t, entry)
			original := checkUpgradeAdmin(t, ctx, cluster, before, before)
			if err := cluster.AdoptAdminKeyring(ctx, old.Keyring, images); !errors.Is(err, ceph.ErrNativeFailure) || strings.Contains(err.Error(), before) {
				t.Fatal("expected redacted stale credential refusal")
			}
			if checkUpgradeAdmin(t, ctx, cluster, before, before) != original {
				t.Fatal("stale input replaced CLI containers")
			}
			interruptAdminCopy(t, ctx, cluster, entry, images)
			partial := checkUpgradeAdmin(t, ctx, cluster, next, before)
			checkAdminRemoved(t, ctx, docker.Client, original, "")
			if err := cluster.AdoptAdminKeyring(ctx, entry, images); err != nil {
				t.Fatal(err)
			}
			recovered := checkUpgradeAdmin(t, ctx, cluster, next, next)
			checkAdminRemoved(t, ctx, docker.Client, partial, "")
			checkNewAdminClient(t, ctx, cluster, next)
			if _, err := cluster.Ceph(ctx, "status"); err != nil {
				t.Fatal(err)
			}
			current, err := cluster.ConnectionConfig(ctx)
			if err != nil || cephxKeyType(t, current.Keyring, "client.admin") != ceph.CipherAES256K {
				t.Fatal("expected an updated admin snapshot")
			}
			harness.ExecCommand(t, ctx, mons[1], "ceph", "status")
			harness.ExecCommand(t, ctx, harness.ToolkitContainer(t, cluster), "rados", "lspools")
			osd, err := cluster.AddOSD(ctx, ceph.OSDOptions{}.WithImage(upgradeToEssential))
			if err != nil {
				t.Fatal(err)
			}
			harness.ExecCommand(t, ctx, osd, "ceph", "status")
			mon, err := mons[0].Replace(ctx, ceph.DaemonOptions{}.WithImage(upgradeToEssential))
			if err != nil {
				t.Fatal(err)
			}
			harness.ExecCommand(t, ctx, mon, "ceph", "status")
			// Interrupt a second adoption and terminate without retrying.
			code, out, err = harness.SessionExec(ctx, mon, "ceph", "auth", "rotate", "--key-type=aes256k", "client.admin")
			if err != nil || code != 0 || adminValue(t, []byte(out)) == next {
				t.Fatal("second admin rotation failed")
			}
			interruptAdminCopy(t, ctx, cluster, []byte(out), images)
			checkAdminRemoved(t, ctx, docker.Client, recovered, "")
			control, err := cluster.ControlContainer(ctx)
			if err != nil {
				t.Fatal("missing replacement control")
			}
			last := [2]string{control.GetContainerID(), harness.ToolkitContainer(t, cluster).GetContainerID()}
			if err := cluster.Terminate(ctx); err != nil {
				t.Fatal("termination after partial adoption failed")
			}
			checkAdminRemoved(t, ctx, docker.Client, last, owner)
		})
	}
}

func migrateServiceKeys(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	mgrs, err := cluster.Managers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mgr := mgrs[0]
	for _, d := range []struct {
		name   string
		rotate func(context.Context) error
	}{{"mgr.u0", mgr.RotateKey}, {"osd.0", osds[0].RotateKey}} {
		if err := d.rotate(ctx); err != nil {
			t.Fatal(err)
		}
		out, err := cluster.Ceph(ctx, "auth", "get", d.name)
		if err != nil || cephxKeyType(t, out, d.name) != ceph.CipherAES {
			t.Fatalf("expected default aes for %s", d.name)
		}
	}
	observer := harness.ObserveCluster(cluster)
	before, err := observer.ManagerStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rotateUpgradeService(t, ctx, mgr, "mgr.u0", "/etc/ceph/mgr.keyring")
	registered, done := context.WithTimeout(ctx, time.Minute)
	defer done()
	if err := clusterutil.Poll(registered, func() (bool, error) {
		after, err := observer.ManagerStatus(registered)
		return after.Available && after.ActiveName == "u0" && before.ActiveGID != after.ActiveGID, err
	}); err != nil {
		t.Fatal("manager did not rejoin with a new gid", err)
	}
	for _, osd := range osds {
		id := strconv.Itoa(osd.ID)
		rotateUpgradeService(t, ctx, osd, "osd."+id, "/var/lib/ceph/osd/ceph-"+id+"/keyring")
		if err := observer.WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	check, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	if err := clusterutil.Poll(check, func() (bool, error) {
		health, err := observer.HealthDetails(check)
		_, found := health.Checks["AUTH_INSECURE_SERVICE_KEY_TYPE"]
		return !found, err
	}); err != nil {
		t.Fatal("legacy service keys after migration", err)
	}
}

func rotateUpgradeService(t *testing.T, ctx context.Context, ctr testcontainers.Container, name, path string) {
	t.Helper()
	code, out, err := harness.SessionExec(ctx, ctr, "sh", "-ec", `umask 077
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
ceph auth rotate --key-type=aes256k "$1" >"$tmp"
ceph-authtool "$2" --import-keyring "$tmp" >/dev/null
ceph auth get "$1"`, "sh", name, path)
	if err != nil || code != 0 {
		t.Fatalf("external rotation failed for %s", name)
	}
	if cephxKeyType(t, []byte(out), name) != ceph.CipherAES256K {
		t.Fatalf("expected aes256k for %s", name)
	}
	if err := ctr.Stop(ctx, nil); err != nil {
		t.Fatalf("stop %s failed", name)
	}
	if err := ctr.Start(ctx); err != nil {
		t.Fatalf("start %s failed", name)
	}
}

func TestRollingUpgradeServiceAdminKeyring(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster := upgradeDaemons(t, ctx, squidToTentacle, false, nil)
	fs, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "servicefs"})
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	mds := fs.MDSs()[0]
	gw, err := rgw.Start(ctx, cluster, rgw.Config{})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gw.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: gw.AccessKey, SecretKey: gw.SecretKey, Region: gw.Region, HTTP: http.DefaultClient}
	payload := []byte("service-bytes")
	client.Request(t, ctx, "PUT", "/service-data", nil, 200)
	client.Request(t, ctx, "PUT", "/service-data/object", payload, 200)
	file := func(mode string) {
		t.Helper()
		code, _, err := harness.SessionExec(ctx, harness.ToolkitContainer(t, cluster), "python3", "-c", `import cephfs,sys
fs=cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=b"servicefs")
fd=fs.open("/probe",sys.argv[1],0o600)
data=b"service-bytes"
if sys.argv[1]=="w":
    if fs.write(fd,data,0)!=len(data): raise RuntimeError("short write")
else:
    if fs.read(fd,0,100)!=data: raise RuntimeError("wrong bytes")
fs.close(fd)
fs.shutdown()`, mode)
		if err != nil || code != 0 {
			t.Fatalf("CephFS %s failed (%d)", mode, code)
		}
	}
	file("w")
	serviceKey := func() string {
		code, out, err := harness.SessionExec(ctx, mds, "cat", "/etc/ceph/mds.keyring")
		if err != nil || code != 0 || out == "" {
			t.Fatal("missing MDS credentials")
		}
		return out
	}
	original := serviceKey()
	targets := []struct {
		name string
		ctr  testcontainers.Container
	}{{"mds." + mds.DaemonName, mds.Container}, {"rgw." + gw.DaemonName, gw.Container}}
	status := func(ctr testcontainers.Container, want bool) {
		t.Helper()
		code, diagnostic, err := harness.SessionExec(ctx, ctr, "ceph", "--connect-timeout", "5", "status")
		if !want && code != 13 && !strings.Contains(strings.ToLower(diagnostic), "permission denied") && !strings.Contains(diagnostic, "EACCES") {
			t.Fatalf("expected stale credential refusal, exit %d", code)
		}
		if err != nil || (code == 0) != want {
			t.Fatalf("service admin status exit %d, want success %v", code, want)
		}
	}
	for _, target := range targets {
		status(target.ctr, true)
	}
	mons, err := cluster.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	code, out, err := harness.SessionExec(ctx, mons[0], "ceph", "auth", "rotate", "--key-type=aes256k", "client.admin")
	if err != nil || code != 0 {
		t.Fatal("admin rotation failed")
	}
	if err := cluster.AdoptAdminKeyring(ctx, []byte(out), ceph.ImageSet{Essential: upgradeToEssential, Client: upgradeToClient}); err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		status(target.ctr, false)
		if err := cluster.RefreshServiceAdminKeyring(ctx, target.name); err != nil {
			t.Fatal(err)
		}
		status(target.ctr, true)
		if err := target.ctr.Stop(ctx, nil); err != nil {
			t.Fatal("service stop failed")
		}
		if err := cluster.RefreshServiceAdminKeyring(ctx, target.name); err == nil {
			t.Fatal("refreshed stopped service")
		}
		if err := target.ctr.Start(ctx); err != nil {
			t.Fatal("service restart failed")
		}
		status(target.ctr, true)
	}
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if original != serviceKey() {
		t.Fatal("MDS credentials changed")
	}
	if _, err := gw.Admin(ctx, "user", "list"); err != nil {
		t.Fatal("gateway administration failed")
	}
	file("r")
	endpoint, err = gw.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client.Endpoint = endpoint
	if !bytes.Equal(client.Request(t, ctx, "GET", "/service-data/object", nil, 200), payload) {
		t.Fatal("S3 data changed")
	}
}
