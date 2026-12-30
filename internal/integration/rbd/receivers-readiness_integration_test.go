package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestMultiClusterRBDReceiverReadiness verifies image-free scope discovery,
// exact owned election, topology changes and independent resumed payload I/O.
func TestMultiClusterRBDReceiverReadiness(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			runRBDReceiverReadiness(t, mode.Host,
				rbdReceiverScope{number: 0},
				rbdReceiverScope{number: 1, source: "ns-a", destination: "ns-b"},
				rbdReceiverScope{number: 4, source: "ns-a", destination: "ns-b", journal: true})
		})
	}
}
