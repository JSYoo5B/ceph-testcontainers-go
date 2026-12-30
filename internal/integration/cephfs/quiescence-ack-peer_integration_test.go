package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Uses the original-process evidence helpers with independent fresh pairs, for
// the receipt of a removed peer.
func TestMultiClusterCephFSOriginalProcessPeerQuiescenceRecovery(t *testing.T) {
	testgate.Docker(t)
	for _, network := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(network.Name, func(t *testing.T) { testCephFSOriginalProcessQuiescenceRecovery(t, network.Host, "peer") })
	}
}
