package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A scoped RGW rate limit as a SUT test condition: User.OverrideRateLimit on
// a bucket the SUT created and on the user itself, against a real gateway.
func TestRGWRateLimitOverride(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWRateLimitOverride(t)
}

// The gateway's own release decides whether a user rate limit works, not the
// release of its cluster.
func TestRGWRateLimitGatewayRelease(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWRateLimitGatewayRelease(t)
}
