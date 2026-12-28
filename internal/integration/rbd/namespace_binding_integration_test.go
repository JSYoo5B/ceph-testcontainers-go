package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// One owner and one receiving pool share their actual cohort across two named
// snapshot mappings and a named automatic-journal mapping, including topology
// changes and independent same-image-name client isolation controls.
func TestMultiClusterRBDNamespaceBinding(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		t.Run(network, func(t *testing.T) { testRBDNamespaceBinding(t, host) })
	}
}
