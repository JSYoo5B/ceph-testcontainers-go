package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkMultiClusterCephFSSnapshotMirrorAndBackup(t *testing.T) {
	testgate.Docker(t)
	runMultiClusterCephFSSnapshotMirrorAndBackup(t, ceph.WithHostNetwork())
}
