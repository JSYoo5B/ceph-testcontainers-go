package cephfs_test

import (
	"context"
	"fmt"
	"slices"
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

func startMixedMDSCluster(t *testing.T, ctx context.Context, older, newer harness.PairRelease, opts ...testcontainers.ContainerCustomizer) *mixedMDSCluster {
	t.Helper()
	m := startMDSClusterOf(t, ctx, newer, older, opts...)
	m.older, m.newer = older, newer
	return m
}

// startMDSClusterOf starts a cluster of release core whose CephFS image, and so
// every MDS that selects none, has release mds. It writes the first files.
func startMDSClusterOf(t *testing.T, ctx context.Context, core, mds harness.PairRelease, opts ...testcontainers.ContainerCustomizer) *mixedMDSCluster {
	t.Helper()
	m := &mixedMDSCluster{}
	images := core.Images
	images.CephFS = mds.Images.CephFS
	opts = append([]testcontainers.ContainerCustomizer{
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1 << 30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
	}, opts...)
	m.cluster, m.client = harness.NewPairCluster(t, harness.CEPHFSRun, images, opts...)
	if facts, err := ceph.FactsOf(m.cluster); err != nil || facts.CephVersion != core.Release {
		t.Fatalf("the cluster runs %q, want %s: %v", facts.CephVersion, core.Release, err)
	}
	m.fs = cephfs.Filesystems(m.cluster)[0]
	if err := m.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	m.old = m.fs.MDSs()[0]
	for _, daemon := range m.fs.MDSs() {
		m.checkMDS(t, ctx, daemon, mds)
	}
	m.clientIO(t, ctx, "seed")
	return m
}

// clientIO runs one phase of cephFSClientScript in the cluster's client, which
// mounts anew each time.
func (m *mixedMDSCluster) clientIO(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	harness.ExecCommand(t, ctx, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, phase)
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

// stopRank stops daemon, which holds rank 0, and fails it. It returns the GID
// that the daemon had before.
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
	m.stopAndFail(t, ctx, daemon)
	return holder.GID
}

// stopAndFail stops daemon and removes its name from the MDS map. It fails the
// name, not the GID read before: an MDS that gets SIGTERM can respawn and take
// its rank again under another GID until the container is killed.
func (m *mixedMDSCluster) stopAndFail(t *testing.T, ctx context.Context, daemon *cephfs.MDS) {
	t.Helper()
	timeout := 10 * time.Second
	if err := daemon.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	harness.CephCommand(t, ctx, m.cluster, "mds", "fail", daemon.DaemonName)
}

// awaitRank waits until daemon is active on rank 0 under a GID other than old.
func (m *mixedMDSCluster) awaitRank(t *testing.T, ctx context.Context, daemon *cephfs.MDS, old uint64) {
	t.Helper()
	if err := m.rankTaken(ctx, daemon, old); err != nil {
		t.Fatal(err)
	}
}

// rankTaken is awaitRank for a test that only records the result.
func (m *mixedMDSCluster) rankTaken(ctx context.Context, daemon *cephfs.MDS, old uint64) error {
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
		return fmt.Errorf("mds.%s did not take rank 0: last %+v: %w", daemon.DaemonName, seen.Value, err)
	}
	return nil
}

// eachMixedMDSCluster runs check on a new cluster in each network mode.
func eachMixedMDSCluster(t *testing.T, older, newer harness.PairRelease, check func(*testing.T, context.Context, *mixedMDSCluster), opts ...testcontainers.ContainerCustomizer) {
	t.Helper()
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			opts := slices.Clone(opts)
			if mode.Host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			check(t, ctx, startMixedMDSCluster(t, ctx, older, newer, opts...))
		})
	}
}

// onMDSBridge runs check on the bridge network, the only mode of the tests
// whose result does not depend on how the daemons are reached.
func onMDSBridge(t *testing.T, check func(*testing.T, context.Context)) {
	t.Helper()
	for _, mode := range harness.NetworkModes(t, "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
			defer cancel()
			check(t, ctx)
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
		m.clientIO(t, ctx, "after-topology")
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
		m.clientIO(t, ctx, "final")
		t.Logf("mds.%s of %s took rank 0 from mds.%s of %s under MONs of %s", standby.DaemonName, newer.Release, m.old.DaemonName, older.Release, newer.Release)
	})
}

func testCephFSReplacementFromAnotherImage(t *testing.T, older, newer harness.PairRelease) {
	eachMixedMDSCluster(t, older, newer, replaceOlderMDS)
}

func testCephFSPatchReplacementFromAnotherImage(t *testing.T, older, newer harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		// The older patch cannot use the aes256k keys that the newer MONs make.
		keys := ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})
		replaceOlderMDS(t, ctx, startMixedMDSCluster(t, ctx, older, newer, keys))
	})
}

// replaceOlderMDS stops the only MDS and starts its replacement from the newer
// image.
func replaceOlderMDS(t *testing.T, ctx context.Context, m *mixedMDSCluster) {
	t.Helper()
	m.replaceOld(t, ctx)
	m.clientIO(t, ctx, "after-topology")
	if err := m.old.RemoveStopped(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
}

// replaceOld moves rank 0 from the only MDS, of the older release, to a
// replacement of the newer one, and returns the replacement. The stopped MDS
// stays owned.
func (m *mixedMDSCluster) replaceOld(t *testing.T, ctx context.Context) *cephfs.MDS {
	t.Helper()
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
	return replacement
}
