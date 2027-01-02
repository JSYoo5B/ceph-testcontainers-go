package integration_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// mixedOSDCluster is a cluster in the middle of an upgrade: its MONs and its
// MGR run the newer release, and its OSDs run both. The upgrade is not
// finished, so require-osd-release stays at the older release. Without that the
// MONs would refuse the older OSDs.
type mixedOSDCluster struct {
	cluster      *ceph.Container
	client       testcontainers.Container
	older, newer harness.PairRelease
}

// startMixedOSDCluster starts a cluster of the older release without OSDs and
// moves its MONs and its MGR to the newer one. The client stays on the older.
func startMixedOSDCluster(t *testing.T, ctx context.Context, older, newer harness.PairRelease, opts ...testcontainers.ContainerCustomizer) *mixedOSDCluster {
	t.Helper()
	m := &mixedOSDCluster{older: older, newer: newer}
	m.cluster, m.client = harness.NewPairCluster(t, ceph.Run, older.Images, append(opts,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(1).WithNoInitialOSDs()),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()))...)
	newest := ceph.DaemonOptions{}.WithImage(newer.Images.Essential)
	for _, old := range clusteraccess.Monitors(t, m.cluster) {
		mon, err := old.Replace(ctx, newest)
		if err != nil {
			t.Fatalf("replace mon.%s: %v", old.DaemonName, err)
		}
		if release, err := mon.Version(ctx); err != nil || release != newer.Release {
			t.Fatalf("mon.%s runs %q, want %s: %v", mon.DaemonName, release, newer.Release, err)
		}
	}
	replaceManager(t, ctx, m.cluster, newer)
	return m
}

// replaceManager adds mgr.u0 of release and removes the only other MGR.
func replaceManager(t *testing.T, ctx context.Context, cluster *ceph.Container, release harness.PairRelease) *ceph.ManagerContainer {
	t.Helper()
	managers := clusteraccess.Managers(t, cluster)
	if len(managers) != 1 {
		t.Fatalf("%d managers, want one", len(managers))
	}
	added, err := cluster.AddManager(ctx, "u0", ceph.DaemonOptions{}.WithImage(release.Images.Essential))
	if err != nil {
		t.Fatal("add the new MGR:", err)
	}
	if found, err := added.Version(ctx); err != nil || found != release.Release {
		t.Fatalf("mgr.u0 runs %q, want %s: %v", found, release.Release, err)
	}
	if err := managers[0].Remove(ctx); err != nil {
		t.Fatal("remove the old MGR:", err)
	}
	return added
}

// osdOptions starts an OSD of release.
func osdOptions(release harness.PairRelease) ceph.OSDOptions {
	return ceph.OSDOptions{}.WithImage(release.Images.Essential)
}

func (m *mixedOSDCluster) addOSD(t *testing.T, ctx context.Context, release harness.PairRelease) *ceph.OSDContainer {
	t.Helper()
	osd, err := m.cluster.AddOSD(ctx, osdOptions(release))
	if err != nil {
		t.Fatalf("add an OSD of %s: %v", release.Release, err)
	}
	return osd
}

// check reads the release of every OSD from the daemon, which must be that of
// its image, and requires OSDs of both releases in an unfinished upgrade.
func (m *mixedOSDCluster) check(t *testing.T, ctx context.Context) {
	t.Helper()
	found := map[string][]int{}
	for _, osd := range clusteraccess.OSDs(t, m.cluster) {
		want := m.older.Release
		if osd.Image() == m.newer.Images.Essential {
			want = m.newer.Release
		}
		release, err := osd.Version(ctx)
		if err != nil || release != want {
			t.Fatalf("osd.%d of %s runs %q, want %s: %v", osd.ID, osd.Image(), release, want, err)
		}
		found[release] = append(found[release], osd.ID)
	}
	if len(found[m.older.Release]) == 0 || len(found[m.newer.Release]) == 0 {
		t.Fatalf("the OSDs run %v, want both %s and %s", found, m.older.Release, m.newer.Release)
	}
	dump := targetedJSON[struct {
		RequireOSDRelease string `json:"require_osd_release"`
	}](t, ctx, m.cluster, "osd", "dump")
	if dump.RequireOSDRelease != m.older.Name {
		t.Fatalf("require_osd_release is %q, want %s: the test does not finish the upgrade", dump.RequireOSDRelease, m.older.Name)
	}
	receipt, err := json.Marshal(map[string]any{"monitors_and_manager": m.newer.Release, "osds": found, "require_osd_release": dump.RequireOSDRelease})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("MIXED_OSD_RECEIPT %s", receipt)
}
