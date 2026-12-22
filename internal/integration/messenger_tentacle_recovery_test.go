//go:build (all || (integration && topology)) && native_regression && (!ci || (ci_optional && (!ci_batch || ci_batch_messenger_tentacle_recovery)))

//ci: timeout=14m job-timeout=25 image-roles=essential,client,cephfs,rgw

package integration_test

import "testing"

// TestTentacleHeldSessionRecovery compares the same client before and after
// the outage. The uninterrupted idle interval can change the ticket phase
// at shutdown. This is a comparison with the original held-session probe.
// Run on 20.2.5 with the secure profile's role images:
//
//	go test -tags=all,native_regression -count=1 -timeout=14m -run '^TestTentacleHeldSessionRecovery$' ./internal/integration
func TestTentacleHeldSessionRecovery(t *testing.T) {
	runMessengerClientSecureProfile(t, tentacleReconnectClient)
}
