package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A cold filesystem retains its original storage and first-start ownership;
// the ordinary sibling is an independent live client/identity control.
func TestNoInitialMDSTopology(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		if !t.Run(network, func(t *testing.T) { testNoInitialMDS(t, host) }) {
			return
		}
	}
}
