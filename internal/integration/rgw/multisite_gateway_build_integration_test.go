package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestMultiClusterRGWDestinationGatewayImage starts a pair whose secondary
// gateway runs a newer build from its first start. The pair with equal builds
// is TestMultiClusterRGWMultisite.
func TestMultiClusterRGWDestinationGatewayImage(t *testing.T) {
	testgate.Docker(t)
	// A Tentacle gateway cannot write its data log on Squid OSDs, so "19+20" is
	// not a pair of this test (docs/guides/releases-and-images.md#mixed-release-runs).
	older, newer := harness.ReleasePair(t, "20+21")
	testDestinationGatewayImage(t, older, newer)
}

// TestMultiClusterRGWReplaceGateway replaces the secondary gateway of a
// running pair by one of the same build, with interruptions that the same
// fixture retries.
func TestMultiClusterRGWReplaceGateway(t *testing.T) {
	testgate.Docker(t)
	testReplaceGateway(t, nil, nil)
}

// TestMultiClusterRGWReplaceGatewayBuild replaces the secondary gateway of a
// running pair by one of the newer release. Clusters and administration clients
// stay on the older one.
func TestMultiClusterRGWReplaceGatewayBuild(t *testing.T) {
	testgate.Docker(t)
	// Not "19+20", as for TestMultiClusterRGWDestinationGatewayImage.
	older, newer := harness.ReleasePair(t, "20+21")
	testReplaceGateway(t, &older, &newer)
}

// TestMultiClusterRGWReplaceGatewayTermination terminates the fixture from
// each partial state of a replacement.
func TestMultiClusterRGWReplaceGatewayTermination(t *testing.T) {
	testgate.Docker(t)
	t.Run("old-stopped", func(t *testing.T) { testReplaceGatewayTermination(t, false) })
	t.Run("successor-started", func(t *testing.T) { testReplaceGatewayTermination(t, true) })
}
