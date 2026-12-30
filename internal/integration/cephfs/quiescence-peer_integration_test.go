package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The receipt of a removed peer gets a fresh cluster pair in each network mode,
// one path and one daemon. The same public receipt survives all three
// observations; no later peer/path generation contaminates its authority.
func TestMultiClusterCephFSOriginalProcessPeerQuiescence(t *testing.T) {
	testgate.Docker(t)
	for _, network := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(network.Name, func(t *testing.T) { runCephFSOriginalProcessQuiescence(t, network.Host, "peer") })
	}
}
