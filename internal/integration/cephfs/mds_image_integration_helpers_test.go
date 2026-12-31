package cephfs_test

import (
	"cmp"
	"context"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// The MDS build that a newer one takes over from.
const (
	olderMDSRelease = "19.2.8"
	olderMDSImage   = "ghcr.io/jsyoo5b/ceph-testcontainers-cephfs:official-19.2.8"
)

// mixedMDSCluster runs the release of the test run, except that the cluster's
// CephFS image, and so its only MDS, is olderMDSImage.
type mixedMDSCluster struct {
	cluster *ceph.Container
	client  testcontainers.Container
	fs      *cephfs.Filesystem
	old     *cephfs.MDS
	// newer is the run's CephFS image and release the run's Ceph release.
	newer, release string
}

func startMixedMDSCluster(t *testing.T, ctx context.Context, host bool) *mixedMDSCluster {
	t.Helper()
	images := harness.IntegrationImageSet(t)
	m := &mixedMDSCluster{newer: cmp.Or(images.CephFS, images.All)}
	essential := cmp.Or(images.Essential, images.All)
	opts := []testcontainers.ContainerCustomizer{
		ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{
			Essential: essential, Client: cmp.Or(images.Client, images.All), CephFS: olderMDSImage})),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1 << 30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
		harness.FunctionalOSDConfig(t),
	}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	m.cluster, m.client = harness.NewServiceClusterRun(t, harness.CEPHFSRun, essential, opts...)
	facts, err := ceph.FactsOf(m.cluster)
	if err != nil {
		t.Fatal(err)
	}
	m.release = facts.CephVersion
	m.fs = cephfs.Filesystems(m.cluster)[0]
	if err := m.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	m.old = m.fs.MDSs()[0]
	m.checkMDS(t, ctx, m.old, olderMDSImage, olderMDSRelease)
	harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "seed")
	return m
}

func (m *mixedMDSCluster) checkMDS(t *testing.T, ctx context.Context, daemon *cephfs.MDS, image, release string) {
	t.Helper()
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
func eachMixedMDSCluster(t *testing.T, check func(*testing.T, context.Context, *mixedMDSCluster)) {
	harness.NeedsCeph(t, "a release newer than the older MDS", "20.2.0")
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			check(t, ctx, startMixedMDSCluster(t, ctx, mode.Host))
		})
	}
}

func testCephFSStandbyFromAnotherImage(t *testing.T) {
	eachMixedMDSCluster(t, func(t *testing.T, ctx context.Context, m *mixedMDSCluster) {
		oldCID := m.old.GetContainerID()
		standby, err := m.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(m.newer))
		if err != nil {
			t.Fatal(err)
		}
		m.checkMDS(t, ctx, standby, m.newer, m.release)
		m.checkMDS(t, ctx, m.old, olderMDSImage, olderMDSRelease)
		if facts, err := ceph.FactsOf(m.cluster); err != nil || facts.Images.CephFS != olderMDSImage || m.old.GetContainerID() != oldCID {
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
		m.checkMDS(t, ctx, standby, m.newer, m.release)
		if standby.GetContainerID() != cid {
			t.Fatal("the restart changed the container")
		}
		harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "final")
		t.Logf("mds.%s of %s took rank 0 from mds.%s of %s under MONs of %s", standby.DaemonName, m.release, m.old.DaemonName, olderMDSRelease, m.release)
	})
}

func testCephFSReplacementFromAnotherImage(t *testing.T) {
	eachMixedMDSCluster(t, func(t *testing.T, ctx context.Context, m *mixedMDSCluster) {
		gid := m.stopRank(t, ctx, m.old)
		replacement, err := m.old.StartReplacement(ctx, cephfs.MDSOptions{}.WithImage(m.newer))
		if err != nil {
			t.Fatal(err)
		}
		m.awaitRank(t, ctx, replacement, gid)
		m.checkMDS(t, ctx, replacement, m.newer, m.release)
		if m.old.Image() != olderMDSImage {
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
