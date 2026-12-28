package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// It needs the netem helper (CEPH_TEST_NETEM_IMAGE, by default
// fault.NetemHelperImage) and an engine that grants it NET_ADMIN; a missing
// one fails the test.
func TestNetworkDelay(t *testing.T) {
	testgate.Docker(t)
	runNetworkDelay(t)
}

// The IPv6 filter of a peer delay, on an IPv6 cluster.
func TestNetworkDelayPeerIPv6(t *testing.T) {
	testgate.Docker(t)
	runNetworkDelayPeerIPv6(t)
}

// The Direction and Phase selectors: connection setup cut toward one OSD
// while sessions that exist keep answering, and one OSD's answers cut at its
// own endpoint through an Inbound profile.
func TestNetworkDirectionAndPhase(t *testing.T) {
	testgate.Docker(t)
	runNetworkDirectionAndPhase(t)
}
