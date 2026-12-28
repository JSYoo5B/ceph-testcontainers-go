package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestOSDSecondFaultDuringBackfill stops a second OSD while the backfill to a
// spare OSD is observably under way, with min_size 2 held by the two remaining
// replicas. It does not cover a fullness policy barrier or a below-min_size
// outage.
func TestOSDSecondFaultDuringBackfill(t *testing.T) {
	testgate.Docker(t)
	testOSDSecondFault(t)
}
