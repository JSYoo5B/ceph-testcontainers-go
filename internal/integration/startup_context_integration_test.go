//go:build all || (integration && diagnostics && (!ci || (ci_topology && (!ci_batch || ci_batch_diagnostics))))

//ci: timeout=20m job-timeout=30 image-roles=essential,client,cephfs,rgw

package integration_test

import "testing"

// TestStartupFailureContext checks, through the public startup only, the
// context that a failed first MON and a failed gateway return.
func TestStartupFailureContext(t *testing.T) {
	t.Run("first MON exits", testFirstMonitorExitContext)
	t.Run("first MON not ready", testFirstMonitorReadinessContext)
	t.Run("gateway exits", testGatewayExitContext)
}
