package cephfs_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func testCephFSTwoRankMDSUpgrade(t *testing.T, older, newer harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		m := startMixedMDSCluster(t, ctx, older, newer, cephfs.WithFilesystems(cephfs.Config{ActiveMDS: 2}))
		const token, pinned = "mds-upgrade", "/pinned"
		cephFSTopologyIO(t, ctx, m.client, m.fs.FilesystemName, token, "seed", 1, "")
		cephFSWaitForPinnedSubtree(t, ctx, m.cluster, m.fs, pinned, 1)
		// The seed may create its file before the pin moves the directory. This one
		// is created while rank 1 is the authority.
		const rankOneFile = pinned + "/created-under-rank-1"
		rankOneBytes := []byte("written under rank 1\x00\xff\n")
		m.peerWrite(t, ctx, m.client, rankOneFile, rankOneBytes)

		if err := m.fs.ScaleMDS(ctx, 1, 0); err != nil {
			t.Fatal(err)
		}
		status := cephFSTopologyStatus(t, ctx, m.fs)
		if owned := m.fs.MDSs(); status.MaxMDS != 1 || len(status.Active) != 1 || len(owned) != 1 {
			t.Fatalf("after the reduction to one rank: %d owned MDSs, %+v", len(owned), status)
		}
		m.old = cephFSOwnedMDS(t, m.fs, status.Active[0].Name)
		m.checkMDS(t, ctx, m.old, older)

		m.replaceOld(t, ctx)
		if err := m.old.RemoveStopped(ctx); err != nil {
			t.Fatal(err)
		}
		// ScaleMDS alone would start the second rank from the cluster's image,
		// which has the older release.
		if _, err := m.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(newer.Images.CephFS)); err != nil {
			t.Fatal(err)
		}
		if err := m.fs.ScaleMDS(ctx, 2, 0); err != nil {
			t.Fatal(err)
		}
		cephFSMDSScaleCounts(t, ctx, m.fs, 2, 0)
		for _, daemon := range m.fs.MDSs() {
			m.checkMDS(t, ctx, daemon, newer)
		}
		cephFSWaitForPinnedSubtree(t, ctx, m.cluster, m.fs, pinned, 1)
		m.peerReads(t, ctx, m.client, rankOneFile, rankOneBytes)
		cephFSTopologyIO(t, ctx, m.client, m.fs.FilesystemName, token, "after-failure", 1, "")
		m.clientIO(t, ctx, "after-topology")
		m.clientIO(t, ctx, "final")
		t.Logf("two ranks moved from %s to %s under MONs of %s", older.Release, newer.Release, newer.Release)
	})
}

func testCephFSStandbyReplayMDSUpgrade(t *testing.T, older, newer harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		m := startMixedMDSCluster(t, ctx, older, newer, cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1}))
		active := cephFSTopologyStatus(t, ctx, m.fs).Active[0].Name
		m.old = cephFSOwnedMDS(t, m.fs, active)

		// The flag changes by command because the fixture's operations wait for
		// the topology of Config.StandbyReplay. They all run while it is off.
		follower := m.standbyReplay(t, ctx, true, 0)
		oldStandby := cephFSOwnedMDS(t, m.fs, follower.Name)
		m.checkMDS(t, ctx, oldStandby, older)
		plain := m.standbyReplay(t, ctx, false, follower.GID)
		if plain.Name != follower.Name {
			t.Fatalf("mds.%s became a standby, not mds.%s", plain.Name, follower.Name)
		}

		next, err := m.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(newer.Images.CephFS))
		if err != nil {
			t.Fatal(err)
		}
		m.checkMDS(t, ctx, next, newer)
		// The MONs may choose any standby, so the older one goes first.
		m.stopAndFail(t, ctx, oldStandby)
		if err := oldStandby.RemoveStopped(ctx); err != nil {
			t.Fatal(err)
		}
		m.awaitRank(t, ctx, next, m.stopRank(t, ctx, m.old))
		if err := m.old.RemoveStopped(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := m.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(newer.Images.CephFS)); err != nil {
			t.Fatal(err)
		}

		follower = m.standbyReplay(t, ctx, true, 0)
		for _, daemon := range m.fs.MDSs() {
			m.checkMDS(t, ctx, daemon, newer)
		}
		m.clientIO(t, ctx, "after-topology")
		m.clientIO(t, ctx, "final")
		t.Logf("mds.%s of %s follows the journal of mds.%s after the upgrade from %s", follower.Name, newer.Release, next.DaemonName, older.Release)
	})
}

// standbyReplay turns standby-replay on or off, and waits until the only
// standby is a follower of rank 0 or a plain standby. It returns that standby,
// whose GID is not old: the MONs fail a follower when the flag goes off, and
// the daemon registers again.
func (m *mixedMDSCluster) standbyReplay(t *testing.T, ctx context.Context, on bool, old uint64) cephfs.MDSDaemonStatus {
	t.Helper()
	harness.CephCommand(t, ctx, m.cluster, "fs", "set", m.fs.FilesystemName, "allow_standby_replay", strconv.FormatBool(on))
	seen, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (*cephfs.FilesystemStatus, bool, error) {
		status, err := m.fs.MDSStatus(probeCtx)
		if err != nil {
			return nil, false, nil
		}
		want, other := status.Standby, status.StandbyReplay
		if on {
			want, other = other, want
		}
		return status, len(status.Active) == 1 && len(want) == 1 && len(other) == 0 && want[0].GID != old, nil
	})
	if err != nil {
		t.Fatalf("standby-replay %t did not settle: last %+v: %v", on, seen.Value, err)
	}
	if on {
		return seen.Value.StandbyReplay[0]
	}
	return seen.Value.Standby[0]
}

func testCephFSScaleBesideMDSOfAnotherImage(t *testing.T, older, newer harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		m := startMixedMDSCluster(t, ctx, older, newer)
		other, err := m.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(newer.Images.CephFS))
		if err != nil {
			t.Fatal(err)
		}
		before := []string{m.old.GetContainerID(), other.GetContainerID()}
		if err := m.fs.ScaleMDS(ctx, 1, 2); err != nil {
			t.Fatal(err)
		}
		cephFSMDSScaleCounts(t, ctx, m.fs, 1, 2)
		daemons := m.fs.MDSs() // in creation order
		for i, want := range []harness.PairRelease{older, newer, older} {
			m.checkMDS(t, ctx, daemons[i], want)
			if i < len(before) && daemons[i].GetContainerID() != before[i] {
				t.Fatalf("ScaleMDS changed the container of mds.%s", daemons[i].DaemonName)
			}
		}
	})
}
