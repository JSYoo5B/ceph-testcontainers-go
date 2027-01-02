package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestRollingUpgradeResumesAfterInterruptions upgrades the same Squid cluster
// to Tentacle with the upgrade stopped part-way in each daemon phase, and then
// resumed forward to the end. Two kinds of stop are exercised:
//
//   - A step that fails half-done: the next container of a MON, and of an OSD,
//     is started from an image that has no ceph-mon or ceph-osd. The old
//     container is already gone, so the daemon is down with its store retained. The cluster keeps serving in the mixed
//     state: the MON quorum is the other two, and the OSD's placement groups
//     have the other two replicas. The step is then resumed from the handle the
//     failed call returned, on the Tentacle image, and the store must be the
//     one the daemon had: the monmap members and addresses are unchanged and
//     every acknowledged write reads back.
//   - A daemon of the old release restarted inside the mixed interval: a Squid
//     MON joins a quorum led by Tentacle, and a Squid OSD reopens its store
//     while the MONs and MGR run Tentacle.
//
// Rollback is not exercised: a Tentacle store is never reopened by Squid.
func TestRollingUpgradeResumesAfterInterruptions(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	mode := harness.NetworkModes(t, "host", "bridge")[0]
	t.Run(mode.Name, func(t *testing.T) { interruptedUpgrade(t, older, newer, mode.Host) })
}

func interruptedUpgrade(t *testing.T, from, to harness.PairRelease, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	// No daemon can start from this image. A role image is no choice here: the
	// roles of an upstream run share one image, which has every daemon.
	withoutCeph := harness.BusyboxImage
	u := startUpgradeCluster(t, ctx, from, to, host, nil)
	cluster := u.cluster
	defer func() {
		t.Logf("INTERRUPTED_UPGRADE_RECEIPT %s", mustMarshal(map[string]any{"from": from.Release, "to": to.Release, "host": host, "steps": u.steps}))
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
	replace := func(name string, release harness.PairRelease) {
		t.Helper()
		next, err := mon[name].Replace(ctx, ceph.DaemonOptions{}.WithImage(release.Images.Essential))
		if err != nil {
			t.Fatalf("replace mon.%s: %v", name, err)
		}
		if v, err := next.Version(ctx); err != nil || v != release.Release {
			t.Fatalf("mon.%s reports %q, want %s: %v", name, v, release.Release, err)
		}
		if got := monmapMembers(t, ctx, cluster); got != identity {
			t.Fatalf("mon.%s replacement changed the monmap:\n%s\n%s", name, identity, got)
		}
		mon[name] = next
	}

	replace("a", to)
	u.step(t, ctx, "mon-a-tentacle", u.layout([2]int{2, 1}, [2]int{1, 0}, [2]int{3, 0}))
	// A Squid MON restarted while a Tentacle MON is in the quorum.
	replace("c", from)
	u.step(t, ctx, "mon-c-restarted-on-squid", u.layout([2]int{2, 1}, [2]int{1, 0}, [2]int{3, 0}))

	// The MON phase stops half-done: mon.b's next container cannot run a MON.
	failed, err := mon["b"].Replace(ctx, ceph.DaemonOptions{}.WithImage(withoutCeph))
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
	replace("b", to)
	u.step(t, ctx, "mon-b-resumed", u.layout([2]int{1, 2}, [2]int{1, 0}, [2]int{3, 0}))
	replace("c", to)
	u.step(t, ctx, "mon-c-tentacle", u.layout([2]int{0, 3}, [2]int{1, 0}, [2]int{3, 0}))
	u.waitMinMonRelease(t, ctx)
	u.upgradeManager(t, ctx, [2]int{0, 3})

	osds, err := cluster.OSDs(ctx)
	if err != nil || len(osds) != 3 {
		t.Fatalf("%d OSDs: %v", len(osds), err)
	}
	// A Squid OSD reopened under Tentacle MONs and MGR.
	osds[2] = u.reopenOSD(t, ctx, osds[2], from)
	u.step(t, ctx, "osd-2-restarted-on-squid", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{3, 0}))
	osds[0] = u.reopenOSD(t, ctx, osds[0], to)
	u.step(t, ctx, "osd-0-tentacle", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{2, 1}))

	// The OSD phase stops half-done: osd.1's next container cannot run an OSD.
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal("before osd.1:", err)
	}
	detached, err := osds[1].Detach(ctx)
	if err != nil {
		t.Fatal("detach osd.1:", err)
	}
	broken, err := detached.Reopen(ctx, ceph.OSDOptions{}.WithImage(withoutCeph))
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
	osds[1] = u.reopenOn(t, ctx, broken, to)
	u.step(t, ctx, "osd-1-resumed", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{1, 2}))
	osds[2] = u.reopenOSD(t, ctx, osds[2], to)
	u.step(t, ctx, "osd-2-tentacle", u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{0, 3}))
	u.finishUpgrade(t, ctx, identity)
}
