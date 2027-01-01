package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestMultiClusterRBDReceiverReadinessDefaultNamespace repeats
// TestMultiClusterRBDReceiverReadiness for scopes that map a namespace to the
// default one of the other site. A release without namespace mapping has
// nothing to test here, so it starts no cluster.
func TestMultiClusterRBDReceiverReadinessDefaultNamespace(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "RBD remote namespace mapping", "20.2.0")
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			runRBDReceiverReadiness(t, mode.Host,
				rbdReceiverScope{number: 2, source: "ns-a"},
				rbdReceiverScope{number: 3, destination: "ns-b"})
		})
	}
}
