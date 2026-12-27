//go:build all || (integration && features && (!ci || (ci_short && (!ci_batch || ci_batch_cephfs_fixtures_data))))

//ci: timeout=60m job-timeout=70 image-roles=essential,client,cephfs

package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// Quincy before 17.2.4 cannot describe a subvolume group and does not name
// pending clones: the group calls refuse before a change there, and a clone
// in the default group works. Later releases create the group and list the
// clone.
func TestCephFSGroupSupportAndPendingClone(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	testCephFSGroupSupportAndPendingClone(t)
}
