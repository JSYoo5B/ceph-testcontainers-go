package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestManagerModulesOnMixedRelease moves only the MGR of a cluster with a
// filesystem to the newer release. Before and after that it creates subvolumes,
// schedules snapshots and quiesces through the MGR modules, and compares the
// schedules with the module's native output.
//
// Two verifications cover the change. The one that was active during it must
// report the MGR, the removed and the added container, as its only gap. The one
// that started afterwards must be clean. The first one fails the finalization,
// which a recorder expects, so the failure archive of the mixed cluster is
// checked too.
func TestManagerModulesOnMixedRelease(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	testManagerModulesOnMixedRelease(t, older, newer)
}
