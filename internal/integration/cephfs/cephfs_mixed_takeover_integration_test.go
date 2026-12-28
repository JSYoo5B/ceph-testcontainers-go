//go:build integration && ci_optional && ci_batch_cephfs_mixed_takeover

//ci: timeout=15m job-timeout=25 image-roles=essential,client,cephfs

package cephfs_test

import "testing"

// This batch needs both the kernel CephFS client and FUSE admission.
func TestCephFSMixedClientMDSTakeover(t *testing.T) {
	testCephFSMixedClientMDSTakeover(t)
}
