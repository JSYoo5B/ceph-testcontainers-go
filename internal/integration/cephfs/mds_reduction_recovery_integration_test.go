//go:build all || (integration && topology && (!ci || (ci_recovery && (!ci_batch || ci_batch_mds_replacements))))

//ci: timeout=50m job-timeout=60 image-roles=essential,client,cephfs

package cephfs_test

import "testing"

// The MON lists the rank that a reduction of the active MDSs retired as
// stopped for good. A dead daemon is still retired with RemoveStopped, and
// still replaced with AddReplacement, after that.
func TestMDSRecoveryAfterReduction(t *testing.T) {
	testMDSRecoveryAfterReduction(t)
}
