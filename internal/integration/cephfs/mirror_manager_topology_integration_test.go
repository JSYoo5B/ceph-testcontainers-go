package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The mirroring module executes peer bootstrap import in the active source
// MGR. Each standby must retain peer-network access when it becomes active;
// clusteraccess.InitialManager(t, source) may already be nil after removing initial MGR a.
func TestMultiClusterCephFSManagerTopology(t *testing.T) {
	testgate.Docker(t)
	testCephFSManagerTopology(t, false)
}
