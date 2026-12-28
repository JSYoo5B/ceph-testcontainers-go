package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// One direction of one OSD pair on the cluster network is cut: the primary's
// packets to its replica. It needs the netem helper (CEPH_TEST_NETEM_IMAGE,
// by default fault.NetemHelperImage) and an engine that grants it NET_ADMIN.
func TestOSDReplicationPeerPathCut(t *testing.T) {
	testgate.Docker(t)
	runOSDReplicationPeerPathCut(t)
}
