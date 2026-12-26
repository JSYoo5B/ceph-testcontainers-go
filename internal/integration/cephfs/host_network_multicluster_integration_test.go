//go:build all || (integration && hostnetwork && multicluster && (!ci || (ci_multicluster && (!ci_batch || ci_batch_multicluster_topology_cephfs_backup))))

//ci: timeout=30m job-timeout=40 image-roles=essential,client,cephfs

package cephfs_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestHostNetworkCephFSSnapshotMirrorAndBackup(t *testing.T) {
	runMultiClusterCephFSSnapshotMirrorAndBackup(t, ceph.WithHostNetwork())
}
