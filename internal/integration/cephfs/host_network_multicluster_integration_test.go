package cephfs_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkCephFSSnapshotMirrorAndBackup(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "per-peer cephfs-mirror counters", "18.2.4")
	runMultiClusterCephFSSnapshotMirrorAndBackup(t, ceph.WithHostNetwork())
}
