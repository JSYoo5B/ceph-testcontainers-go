package cephfs_test

import (
	"context"
	_ "embed"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func cephFSTopologyStatus(t *testing.T, ctx context.Context, fs *cephfs.Filesystem) *cephfs.FilesystemStatus {
	t.Helper()
	status, err := fs.MDSStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

func cephFSOwnedMDS(t *testing.T, fs *cephfs.Filesystem, name string) *cephfs.MDS {
	t.Helper()
	for _, daemon := range fs.MDSs() {
		if daemon.DaemonName == name {
			return daemon
		}
	}
	t.Fatalf("filesystem %s does not own mds.%s", fs.FilesystemName, name)
	return nil
}

func cephFSOwnedFilesystem(t *testing.T, cluster *ceph.Container, name string) *cephfs.Filesystem {
	t.Helper()
	for _, fs := range cephfs.Filesystems(cluster) {
		if fs.FilesystemName == name {
			return fs
		}
	}
	t.Fatalf("cluster initial composition does not own filesystem %s", name)
	return nil
}

// cephFSKillMDS ends the daemon with SIGKILL, so it cannot tell the MON that
// it leaves or flush anything.
func cephFSKillMDS(t *testing.T, ctx context.Context, daemon *cephfs.MDS) {
	t.Helper()
	harness.KillContainer(t, ctx, "mds."+daemon.DaemonName, daemon)
}

func cephFSWaitForReplacement(t *testing.T, parent context.Context, fs *cephfs.Filesystem, old, standby cephfs.MDSDaemonStatus) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	want := expect.MDSs{Ranks: []expect.MDSRank{{Rank: old.Rank, Name: standby.Name, GID: standby.GID, NotGID: old.GID}}, Owned: true, AllRanksActive: true}
	var last expect.MDSEvaluation
	var lastErr error
	for {
		status, err := fs.MDSStatus(ctx)
		last, lastErr = evaluateMDSs(status, err, want)
		if lastErr == nil && last.Matched {
			t.Logf("native MDS failover: rank=%d old=%s/%d new=%s/%d", old.Rank, old.Name, old.GID, standby.Name, standby.GID)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("owned standby never replaced failed rank: error=%v status=%v", lastErr, last)
		case <-time.After(time.Second):
		}
	}
}

func cephFSTopologyIO(t *testing.T, parent context.Context, client testcontainers.Container, filesystem, token, phase string, pin int, pool string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	code, reader, err := client.Exec(ctx, []string{"python3", "-c", cephFSTopologyIOScript, filesystem, token, phase, strconv.Itoa(pin), pool}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	output, err := io.ReadAll(reader)
	if err != nil || code != 0 {
		t.Fatalf("fresh libcephfs %s session on %s: exit=%d error=%v output=%s", phase, filesystem, code, err, output)
	}
	t.Logf("native CephFS session: %s", strings.TrimSpace(string(output)))
}

//go:embed scripts/topology_io.py
var cephFSTopologyIOScript string
