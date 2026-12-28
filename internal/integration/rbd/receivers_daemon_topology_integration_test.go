package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestMultiClusterRBDMirrorDaemonTopology proves Ceph's native pool leader
// election, rather than counting containers. Two processes share one receiving
// pool/peer and retain replicated image identities across process membership
// changes. Native clients compare bytes; only rbd-mirror copies image data.
func TestMultiClusterRBDMirrorDaemonTopology(t *testing.T) {
	testgate.Docker(t)
	testMultiClusterRBDMirrorDaemonTopology(t)
}
