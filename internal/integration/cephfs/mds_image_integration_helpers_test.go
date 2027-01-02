package cephfs_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// mixedMDSCluster runs the newer release of a pair, except that the cluster's
// CephFS image, and so its only MDS, has the older one.
type mixedMDSCluster struct {
	cluster      *ceph.Container
	client       testcontainers.Container
	fs           *cephfs.Filesystem
	old          *cephfs.MDS
	older, newer harness.PairRelease
}

func startMixedMDSCluster(t *testing.T, ctx context.Context, older, newer harness.PairRelease, host bool) *mixedMDSCluster {
	t.Helper()
	m := &mixedMDSCluster{older: older, newer: newer}
	images := newer.Images
	images.CephFS = older.Images.CephFS
	opts := []testcontainers.ContainerCustomizer{
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1 << 30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
	}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	m.cluster, m.client = harness.NewPairCluster(t, harness.CEPHFSRun, images, opts...)
	if facts, err := ceph.FactsOf(m.cluster); err != nil || facts.CephVersion != newer.Release {
		t.Fatalf("the cluster runs %q, want %s: %v", facts.CephVersion, newer.Release, err)
	}
	m.fs = cephfs.Filesystems(m.cluster)[0]
	if err := m.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	m.old = m.fs.MDSs()[0]
	m.checkMDS(t, ctx, m.old, older)
	harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "seed")
	return m
}

func (m *mixedMDSCluster) checkMDS(t *testing.T, ctx context.Context, daemon *cephfs.MDS, want harness.PairRelease) {
	t.Helper()
	image, release := want.Images.CephFS, want.Release
	version, err := daemon.Version(ctx)
	if err != nil || version != release || daemon.Image() != image {
		t.Fatalf("mds.%s runs %q from %q, want %s from %s: %v", daemon.DaemonName, version, daemon.Image(), release, image, err)
	}
	info, err := daemon.Inspect(ctx)
	if err != nil || info.Config.Image != image {
		t.Fatalf("container of mds.%s: %+v, %v, want image %s", daemon.DaemonName, info, err, image)
	}
}

// stopRank stops daemon, which holds rank 0, and fails its GID. It returns
// that GID.
func (m *mixedMDSCluster) stopRank(t *testing.T, ctx context.Context, daemon *cephfs.MDS) uint64 {
	t.Helper()
	status, err := m.fs.MDSStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	holder, ok := activeRank(status, 0)
	if !ok || holder.Name != daemon.DaemonName {
		t.Fatalf("rank 0 is not on mds.%s: %+v", daemon.DaemonName, status)
	}
	timeout := 10 * time.Second
	if err := daemon.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	if _, err := m.cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(holder.GID, 10)); err != nil {
		t.Fatal(err)
	}
	return holder.GID
}

// awaitRank waits until daemon is active on rank 0 under a GID other than old.
func (m *mixedMDSCluster) awaitRank(t *testing.T, ctx context.Context, daemon *cephfs.MDS, old uint64) {
	t.Helper()
	want := expect.MDSs{Ranks: []expect.MDSRank{{Rank: 0, Name: daemon.DaemonName, NotGID: old}}, Owned: true, Exact: true}
	seen, err := harness.Observe(ctx, 3*time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (*cephfs.FilesystemStatus, bool, error) {
		status, err := m.fs.MDSStatus(probeCtx)
		if err != nil {
			return nil, false, nil
		}
		got, err := want.Evaluate(*status)
		return status, err == nil && got.Matched, err
	})
	if err != nil {
		t.Fatalf("mds.%s did not take rank 0: last %+v: %v", daemon.DaemonName, seen.Value, err)
	}
}

// eachMixedMDSCluster runs check on a new cluster in each network mode.
func eachMixedMDSCluster(t *testing.T, older, newer harness.PairRelease, check func(*testing.T, context.Context, *mixedMDSCluster)) {
	t.Helper()
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			check(t, ctx, startMixedMDSCluster(t, ctx, older, newer, mode.Host))
		})
	}
}

func testCephFSStandbyFromAnotherImage(t *testing.T, older, newer harness.PairRelease) {
	eachMixedMDSCluster(t, older, newer, func(t *testing.T, ctx context.Context, m *mixedMDSCluster) {
		oldCID := m.old.GetContainerID()
		standby, err := m.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(m.newer.Images.CephFS))
		if err != nil {
			t.Fatal(err)
		}
		m.checkMDS(t, ctx, standby, m.newer)
		m.checkMDS(t, ctx, m.old, m.older)
		if facts, err := ceph.FactsOf(m.cluster); err != nil || facts.Images.CephFS != m.older.Images.CephFS || m.old.GetContainerID() != oldCID {
			t.Fatalf("the standby changed the cluster's image or the active MDS: %+v, %v", facts.Images, err)
		}

		m.awaitRank(t, ctx, standby, m.stopRank(t, ctx, m.old))
		harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "after-topology")
		if err := m.old.RemoveStopped(ctx); err != nil {
			t.Fatal(err)
		}

		cid := standby.GetContainerID()
		gid := m.stopRank(t, ctx, standby)
		if err := standby.Start(ctx); err != nil {
			t.Fatal(err)
		}
		m.awaitRank(t, ctx, standby, gid)
		m.checkMDS(t, ctx, standby, m.newer)
		if standby.GetContainerID() != cid {
			t.Fatal("the restart changed the container")
		}
		harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "final")
		t.Logf("mds.%s of %s took rank 0 from mds.%s of %s under MONs of %s", standby.DaemonName, newer.Release, m.old.DaemonName, older.Release, newer.Release)
	})
}

func testCephFSReplacementFromAnotherImage(t *testing.T, older, newer harness.PairRelease) {
	eachMixedMDSCluster(t, older, newer, func(t *testing.T, ctx context.Context, m *mixedMDSCluster) {
		gid := m.stopRank(t, ctx, m.old)
		replacement, err := m.old.StartReplacement(ctx, cephfs.MDSOptions{}.WithImage(m.newer.Images.CephFS))
		if err != nil {
			t.Fatal(err)
		}
		m.awaitRank(t, ctx, replacement, gid)
		m.checkMDS(t, ctx, replacement, m.newer)
		if m.old.Image() != m.older.Images.CephFS {
			t.Fatalf("the stopped MDS reports image %q", m.old.Image())
		}
		harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "after-topology")
		if err := m.old.RemoveStopped(ctx); err != nil {
			t.Fatal(err)
		}
		if err := m.fs.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
	})
}
