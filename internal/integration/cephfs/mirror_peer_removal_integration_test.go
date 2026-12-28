package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Actual PUBLIC BeginPeerRemoval is required. No private attestation callback or
// experimental stopped-process quiescence helper participates in this parent.
// The wrapper runs real peer_remove to completion before losing one response.
func TestMultiClusterCephFSPeerRemovalDrain(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) { testCephFSPeerRemovalDrain(t, host) })
	}
}
