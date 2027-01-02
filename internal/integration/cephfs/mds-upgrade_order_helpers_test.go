package cephfs_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/containerd/errdefs"
)

// mdsStartBound is the context of a start whose result Ceph decides.
const mdsStartBound = 4 * time.Minute

// testCephFSMDSOfOtherRelease starts an MDS of release other on a cluster that
// runs serving, as a standby and as a replacement.
func testCephFSMDSOfOtherRelease(t *testing.T, serving, other harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		t.Run("standby", func(t *testing.T) { addMDSOfOtherRelease(t, ctx, serving, other) })
		t.Run("replacement", func(t *testing.T) { replaceMDSWithOtherRelease(t, ctx, serving, other) })
	})
}

func addMDSOfOtherRelease(t *testing.T, ctx context.Context, serving, other harness.PairRelease) {
	m := startMDSClusterOf(t, ctx, serving, serving)
	daemon, err := m.startOther(t, ctx, other, m.fs.AddMDS)
	status := cephFSTopologyStatus(t, ctx, m.fs)
	if active, ok := activeRank(status, 0); !ok || active.Name != m.old.DaemonName {
		t.Fatalf("rank 0 left mds.%s when another MDS started: %+v", m.old.DaemonName, status)
	}
	m.clientIO(t, ctx, "after-topology")
	if err == nil {
		gid := m.stopRank(t, ctx, m.old)
		t.Logf("MDS_RELEASE_ORDER standby of %s beside an MDS of %s: %s", other.Release, serving.Release, m.served(ctx, daemon, gid))
	}
	m.terminate(t, ctx)
}

func replaceMDSWithOtherRelease(t *testing.T, ctx context.Context, serving, other harness.PairRelease) {
	m := startMDSClusterOf(t, ctx, serving, serving)
	option := cephfs.MDSOptions{}.WithImage(other.Images.CephFS)
	if daemon, err := m.old.StartReplacement(ctx, option); daemon != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("replacement of a running MDS: %v, %v, want ErrInvalidRequest", daemon, err)
	}
	if owned := m.fs.MDSs(); len(owned) != 1 || len(clusteraccess.ServiceContainers(t, m.cluster)) != 1 {
		t.Fatalf("the refused replacement left %d owned MDSs", len(owned))
	}
	m.clientIO(t, ctx, "after-topology")

	gid := m.stopRank(t, ctx, m.old)
	// A refusal before the start would say nothing about the two releases.
	if status := cephFSTopologyStatus(t, ctx, m.fs); len(status.Active)+len(status.Standby) != 0 {
		t.Fatalf("the stopped MDS is still registered: %+v", status)
	}
	daemon, err := m.startOther(t, ctx, other, m.old.StartReplacement)
	if err == nil {
		t.Logf("MDS_RELEASE_ORDER replacement of %s for an MDS of %s: %s", other.Release, serving.Release, m.served(ctx, daemon, gid))
	}
	m.terminate(t, ctx)
}

// startOther calls start with the image of other and checks what the fixture
// controls: the call ends with its context, and a returned MDS is owned and
// runs the chosen image.
func (m *mixedMDSCluster) startOther(t *testing.T, ctx context.Context, other harness.PairRelease, start func(context.Context, ...cephfs.MDSOptions) (*cephfs.MDS, error)) (*cephfs.MDS, error) {
	t.Helper()
	bounded, cancel := context.WithTimeout(ctx, mdsStartBound)
	defer cancel()
	began := time.Now()
	daemon, err := start(bounded, cephfs.MDSOptions{}.WithImage(other.Images.CephFS))
	if took := time.Since(began); took > mdsStartBound+30*time.Second {
		t.Fatalf("the start returned %s after it began, with a context of %s", took, mdsStartBound)
	}
	if daemon != nil && !slices.Contains(m.fs.MDSs(), daemon) {
		t.Fatalf("mds.%s is not owned by the filesystem", daemon.DaemonName)
	}
	if err != nil {
		t.Logf("MDS_RELEASE_ORDER an MDS of %s did not start: invalid request=%t, deadline=%t, returned a handle=%t: %v", other.Release,
			errors.Is(err, ceph.ErrInvalidRequest), errors.Is(err, context.DeadlineExceeded), daemon != nil, err)
		return daemon, err
	}
	m.checkMDS(t, ctx, daemon, other)
	return daemon, nil
}

// served says whether daemon took rank 0 from gid and served the files written
// before. Neither is a contract of the fixture.
func (m *mixedMDSCluster) served(ctx context.Context, daemon *cephfs.MDS, gid uint64) string {
	if err := m.rankTaken(ctx, daemon, gid); err != nil {
		return err.Error()
	}
	bounded, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	code, out, err := harness.SessionExec(bounded, m.client, "python3", "-c", cephFSClientScript, m.fs.FilesystemName, "final")
	if err != nil || code != 0 {
		return "took rank 0, and a client failed: " + out
	}
	return "took rank 0, and a client read the files back"
}

// terminate ends the cluster and checks that no MDS container is left.
func (m *mixedMDSCluster) terminate(t *testing.T, ctx context.Context) {
	t.Helper()
	daemons := m.fs.MDSs()
	if err := m.client.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.cluster.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, daemon := range daemons {
		if _, err := daemon.State(ctx); !errdefs.IsNotFound(err) {
			t.Errorf("the container of mds.%s is left after Terminate: %v", daemon.DaemonName, err)
		}
	}
}
