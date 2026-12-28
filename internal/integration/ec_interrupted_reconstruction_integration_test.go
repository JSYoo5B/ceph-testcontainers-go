package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestECInterruptedReconstruction reuses the compound-fault orchestration with
// an explicit 2+1 EC pool. A backfill destination's advanced, unfinished cursor
// is required before its retained instance is stopped.
func TestECInterruptedReconstruction(t *testing.T) {
	testgate.Docker(t)
	testOSDSecondFaultPool(t, true)
}
