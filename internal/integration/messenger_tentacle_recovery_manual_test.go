package integration_test

import (
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestTentacleHeldSessionRecovery compares the same client before and after
// a 15 s MON outage. Set CEPH_TEST_TENTACLE_RECOVERY=short-tickets
// to diagnose the timing-dependent native refusal with 12 s tickets.
// Run on 20.2.5 with the secure profile's role images:
//
//	go test -count=1 -timeout=14m -run '^TestTentacleHeldSessionRecovery$' ./internal/integration
func TestTentacleHeldSessionRecovery(t *testing.T) {
	testgate.Manual(t)
	ttl, probe, err := tentacleRecoveryProfile(os.Getenv("CEPH_TEST_TENTACLE_RECOVERY"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Tentacle held-session recovery with %s tickets", ttl)
	runMessengerClientSecureProfile(t, ttl, probe)
}
