package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Fresh pairs prove policy-only construction and explicit delayed process
// ownership, followed by independent source/destination client payload checks.
func TestMultiClusterNoInitialMirrorDaemons(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		t.Run(network, func(t *testing.T) {
			t.Run("rbd-snapshot-normal-first", func(t *testing.T) { runMirrorInitialRBD(t, host, false) })
			t.Run("rbd-journal-partial-first", func(t *testing.T) { runMirrorInitialRBD(t, host, true) })
			t.Run("cephfs-normal-first", func(t *testing.T) { runMirrorInitialCephFS(t, host) })
		})
	}
}
