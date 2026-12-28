package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Docker CID ownership and native name/GID observations are independent. This
// fixture does not infer a native GID from an MDS-role process or socket.
func TestStoppedMDSRetirementTopology(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		if !t.Run(network, func(t *testing.T) { testStoppedMDSRetirement(t, host) }) {
			return
		}
	}
}
