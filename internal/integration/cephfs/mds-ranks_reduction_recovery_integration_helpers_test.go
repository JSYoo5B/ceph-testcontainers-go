package cephfs_test

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func testMDSRecoveryAfterReduction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	fs, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "reduced", ActiveMDS: 2, StandbyMDS: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.ScaleMDS(ctx, 1, 1); err != nil {
		t.Fatal(err)
	}
	reductionStoppedRanks(t, ctx, cluster, fs)

	// The standby takes the rank over, and the dead daemon is retired.
	before := cephFSTopologyStatus(t, ctx, fs)
	if len(before.Active) != 1 || len(before.Standby) != 1 {
		t.Fatalf("status after the reduction: %+v", before)
	}
	dead := reductionFailActive(t, ctx, cluster, fs)
	cephFSWaitForReplacement(t, ctx, fs, before.Active[0], before.Standby[0])
	if err := dead.RemoveStopped(ctx); err != nil {
		t.Fatal("RemoveStopped after a reduction:", err)
	}
	if slices.Contains(fs.MDSs(), dead) {
		t.Fatal("the retired daemon is still owned")
	}
	if err := fs.ScaleMDS(ctx, 1, 0); err != nil {
		t.Fatal(err)
	}

	// Without a standby, the only daemon is replaced explicitly.
	dead = reductionFailActive(t, ctx, cluster, fs)
	replacement, err := dead.AddReplacement(ctx) //nolint:staticcheck // the deprecated method keeps its native test
	if err != nil {
		t.Fatal("AddReplacement after a reduction:", err)
	}
	if err := dead.RemoveStopped(ctx); err != nil {
		t.Fatal("RemoveStopped after a replacement:", err)
	}
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	after := cephFSTopologyStatus(t, ctx, fs)
	if len(after.Active) != 1 || after.Active[0].Name != replacement.DaemonName || !slices.Equal(fs.MDSs(), []*cephfs.MDS{replacement}) {
		t.Fatalf("status after the replacement: %+v", after)
	}
	t.Logf("MDS_REDUCTION_RECOVERY stopped=%v retired=true replaced=true", reductionStoppedRanks(t, ctx, cluster, fs))
}

// reductionFailActive kills the container of the active daemon and fails its
// native GID.
func reductionFailActive(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem) *cephfs.MDS {
	t.Helper()
	status := cephFSTopologyStatus(t, ctx, fs)
	if len(status.Active) != 1 {
		t.Fatalf("status before the failure: %+v", status)
	}
	active := cephFSOwnedMDS(t, fs, status.Active[0].Name)
	cephFSKillMDS(t, ctx, active)
	if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(status.Active[0].GID, 10)); err != nil {
		t.Fatal(err)
	}
	return active
}

// reductionStoppedRanks reads the native map and requires rank 1 alone among
// the stopped ranks, above max_mds, so that the recovery calls meet it.
func reductionStoppedRanks(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem) []int {
	t.Helper()
	data, err := cluster.Ceph(ctx, "fs", "get", fs.FilesystemName, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var native struct {
		MDSMap struct {
			Max     int   `json:"max_mds"`
			In      []int `json:"in"`
			Stopped []int `json:"stopped"`
		} `json:"mdsmap"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		t.Fatal(err)
	}
	if native.MDSMap.Max != 1 || !slices.Equal(native.MDSMap.In, []int{0}) || !slices.Equal(native.MDSMap.Stopped, []int{1}) {
		t.Fatalf("native ranks after the reduction: %+v", native.MDSMap)
	}
	return native.MDSMap.Stopped
}
