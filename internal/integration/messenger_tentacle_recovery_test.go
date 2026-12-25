//go:build (all || (integration && topology)) && native_regression && (!ci || (ci_optional && (!ci_batch || ci_batch_messenger_tentacle_recovery)))

//ci: timeout=14m job-timeout=25 image-roles=essential,client,cephfs,rgw

package integration_test

import (
	"os"
	"testing"
)

// TestTentacleHeldSessionRecovery compares the same client before and after
// a 15 s MON outage. Set CEPH_TEST_TENTACLE_RECOVERY=short-tickets
// to diagnose the timing-dependent native refusal with 12 s tickets.
// Run on 20.2.5 with the secure profile's role images:
//
//	go test -tags=all,native_regression -count=1 -timeout=14m -run '^TestTentacleHeldSessionRecovery$' ./internal/integration
func TestTentacleHeldSessionRecovery(t *testing.T) {
	ttl, probe, err := tentacleRecoveryProfile(os.Getenv("CEPH_TEST_TENTACLE_RECOVERY"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Tentacle held-session recovery with %s tickets", ttl)
	runMessengerClientSecureProfile(t, ttl, probe)
}
