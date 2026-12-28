package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestOSDFullnessBarrierDuringBackfill makes the backfill destination refuse
// backfill through Ceph's own backfillfull policy (ratio overrides, no disk is
// filled), once as the revocation of a reservation that had been granted and
// once as a refusal at admission, and shows that lifting the policy lets the
// recovery finish with every acknowledged object intact. It does not cover
// recovery_toofull (the full ratio), physical capacity exhaustion, a second
// OSD fault, or client writes during the barrier.
func TestOSDFullnessBarrierDuringBackfill(t *testing.T) {
	testgate.Docker(t)
	testOSDFullnessBarrier(t)
}
