package cephfs_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestCephFSPinTimingProfile applies the profile on the release under test and
// reads the value each active MDS uses, before and after the restore.
// TestCephFSPinTimingQualification measures its effect.
func TestCephFSPinTimingProfile(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	harness.NeedsTimingProfile(t, ctx, qualified.DirectoryPins, "CEPH_TEST_CEPHFS_IMAGE", "ceph-mds")
	cluster, _ := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)),
		cephfs.WithFilesystems(cephfs.Config{Name: "pin-timing", ActiveMDS: 2}))
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 2 {
		t.Fatalf("MDS status: %+v %v", status, err)
	}
	effective := func(want int) {
		t.Helper()
		for _, mds := range status.Active {
			pinTimingEffective(t, ctx, cluster, "mds."+mds.Name, want)
		}
	}
	effective(5)
	changes, err := fs.OverrideTiming(ctx, cephfs.TimingProfile{DirectoryPins: true})
	if err != nil || len(changes) != 2 {
		t.Fatalf("apply the profile: %d handles, %v", len(changes), err)
	}
	effective(1)
	for _, change := range slices.Backward(changes) {
		if err := change.Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	effective(5)
}
