package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// As TestMultiClusterCephFSOriginalProcessPeerQuiescenceRecovery, for the
// receipt of a removed directory.
func TestMultiClusterCephFSOriginalProcessDirectoryQuiescenceRecovery(t *testing.T) {
	testgate.Docker(t)
	for _, network := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(network.Name, func(t *testing.T) { testCephFSOriginalProcessQuiescenceRecovery(t, network.Host, "directory") })
	}
}
