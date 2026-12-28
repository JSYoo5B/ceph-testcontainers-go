package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestStartupFailureContext checks, through the public startup only, the
// context that a failed first MON and a failed gateway return.
func TestStartupFailureContext(t *testing.T) {
	testgate.Docker(t)
	t.Run("first MON exits", testFirstMonitorExitContext)
	t.Run("first MON not ready", testFirstMonitorReadinessContext)
	t.Run("gateway exits", testGatewayExitContext)
}
