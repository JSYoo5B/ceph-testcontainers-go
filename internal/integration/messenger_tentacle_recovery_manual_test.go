package integration_test

import (
	"context"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// heldSessionRelease is the patch on which the reconnect timing of the held
// session was measured (issue #1679). The ticket and hunt timing that the test
// selects says nothing about another patch.
const heldSessionRelease = "20.2.5"

// TestTentacleHeldSessionRecovery compares the same client before and after
// a 15 s MON outage. Set CEPH_TEST_TENTACLE_RECOVERY=short-tickets
// to diagnose the timing-dependent native refusal with 12 s tickets.
// It runs on one patch only:
//
//	python3 .github/scripts/tests.py run TestTentacleHeldSessionRecovery --release 20.2.5
func TestTentacleHeldSessionRecovery(t *testing.T) {
	testgate.Manual(t)
	harness.OnlyCeph(t, "the held-session comparison", heldSessionRelease)
	ttl, probe, err := tentacleRecoveryProfile(os.Getenv("CEPH_TEST_TENTACLE_RECOVERY"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Tentacle held-session recovery with %s tickets", ttl)
	runMessengerClientSecureProfile(t, ttl, func(*testing.T, context.Context, *ceph.Container) reconnectProbe { return tentacleReconnect(probe) })
}
