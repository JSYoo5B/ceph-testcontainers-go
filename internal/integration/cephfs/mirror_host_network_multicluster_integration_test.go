package cephfs_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkCephFSSnapshotMirrorAndBackup(t *testing.T) {
	testgate.Docker(t)
	runMultiClusterCephFSSnapshotMirrorAndBackup(t, ceph.WithHostNetwork())
}
