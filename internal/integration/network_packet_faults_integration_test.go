package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// It needs the netem helper (CEPH_TEST_NETEM_IMAGE, by default
// fault.NetemHelperImage) and an engine that grants it NET_ADMIN; a missing
// one fails the test.
func TestNetworkPacketFaults(t *testing.T) {
	testgate.Docker(t)
	testNetworkPacketFaults(t, false)
}

// The same profiles through the IPv6 filter of a peer, on an IPv6 cluster.
func TestNetworkPacketFaultsIPv6(t *testing.T) {
	testgate.Docker(t)
	testNetworkPacketFaults(t, true)
}
