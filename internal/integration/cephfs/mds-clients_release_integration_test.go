package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A libcephfs client of the older release keeps its session, its open file and
// its flock while the MDS moves to the newer release. Before the move, the older
// MDS works with the newer MGR on a subvolume snapshot and its clone. After it,
// clients of both releases read each other's bytes, and the older one reads a
// new snapshot and is refused at a quota.
//
// The client has no request in flight during the move. Requests that the MDS
// has answered but not made durable ("unsafe" ones) are not covered: they need
// a held MDS journal, which would be a second fault in the same step.
func TestCephFSOlderClientKeepsSessionOverMDSUpgrade(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	testCephFSOlderClientKeepsSessionOverMDSUpgrade(t, older, newer)
}

// A libcephfs client of the newer release works on a cluster of the older one:
// it exchanges bytes and a flock with an older client, reads a snapshot and is
// refused at a quota.
func TestCephFSNewerClientOnOlderCluster(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	testCephFSNewerClientOnOlderCluster(t, older, newer)
}
