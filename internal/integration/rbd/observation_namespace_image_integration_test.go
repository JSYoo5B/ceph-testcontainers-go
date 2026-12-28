package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Scoped image observations share one original owner across mixed native modes.
// Data/checkpoint delivery is independently checked after readiness; no image
// observer creates a policy, process, checkpoint or new cleanup owner.
func TestMultiClusterRBDNamespaceImageObservation(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		if !t.Run(network, func(t *testing.T) { testRBDNamespaceImageObservation(t, host) }) {
			return // A failed fixture must not start the next network.
		}
	}
}
