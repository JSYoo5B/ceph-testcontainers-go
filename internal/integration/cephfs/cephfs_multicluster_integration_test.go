package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// This exercises two separate mechanisms: an application snapshot archive and
// the native cephfs-mirror daemon. The archive is deliberately a small fixture
// format, not a general-purpose filesystem backup utility.
func TestMultiClusterCephFSSnapshotMirrorAndBackup(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "per-peer cephfs-mirror counters", "18.2.4")
	runMultiClusterCephFSSnapshotMirrorAndBackup(t)
}
