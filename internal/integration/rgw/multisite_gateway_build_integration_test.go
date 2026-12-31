package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestMultiClusterRGWDestinationGatewayImage starts a pair whose secondary
// gateway runs a newer build from its first start. The pair with equal builds
// is TestMultiClusterRGWMultisite.
func TestMultiClusterRGWDestinationGatewayImage(t *testing.T) {
	testgate.Docker(t)
	testDestinationGatewayImage(t)
}

// TestMultiClusterRGWReplaceGateway replaces the secondary gateway of a
// running pair, with interruptions that the same fixture retries.
func TestMultiClusterRGWReplaceGateway(t *testing.T) {
	testgate.Docker(t)
	t.Run("same-build", func(t *testing.T) { testReplaceGateway(t, false) })
	t.Run("changed-build", func(t *testing.T) { testReplaceGateway(t, true) })
}

// TestMultiClusterRGWReplaceGatewayTermination terminates the fixture from
// each partial state of a replacement.
func TestMultiClusterRGWReplaceGatewayTermination(t *testing.T) {
	testgate.Docker(t)
	t.Run("old-stopped", func(t *testing.T) { testReplaceGatewayTermination(t, false) })
	t.Run("successor-started", func(t *testing.T) { testReplaceGatewayTermination(t, true) })
}
