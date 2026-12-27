//go:build all || (integration && features && (!ci || (ci_short && (!ci_batch || ci_batch_cephfs_fixtures_admin))))

//ci: timeout=60m job-timeout=70 image-roles=essential,client,cephfs

package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// The only MDS of another filesystem is dead and no standby can replace it. The
// MON keeps its row and, on some releases, clears its affinity when a
// filesystem is removed; Remove returns although no beacon will restore it.
func TestCephFSRemovalWithDeadSurvivor(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	testCephFSRemovalWithDeadSurvivor(t)
}
