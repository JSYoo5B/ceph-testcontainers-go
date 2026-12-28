//go:build (all || integration) && ((cephfs_fuse && !ci) || (ci_optional && (!ci_batch || ci_batch_cephfs_fuse)))

//ci: timeout=20m job-timeout=30 image-roles=essential,client,cephfs

// The ceph-fuse client containers need /dev/fuse, CAP_SYS_ADMIN and an
// unconfined AppArmor profile, which no required CI environment is proven
// to allow, so this is an optional batch: build it with the cephfs_fuse tag
// (go test -tags all,cephfs_fuse) or run it with tag_scenarios.py optional
// --batch cephfs_fuse.

package cephfs_test

import "testing"

// A path-restricted CephX identity mounts its directory with ceph-fuse in
// client containers that get /dev/fuse, CAP_SYS_ADMIN and an unconfined
// AppArmor profile; smaller settings are refused with a typed reason before
// any mount. Bytes written through the mount are read back through
// libcephfs, two mounts contend for one POSIX record lock that the MDS holds
// waiting, and a killed, an unmounted and a cancelled ceph-fuse leave no
// mount, process, session or container behind once cleaned up.
func TestCephFSFuseMount(t *testing.T) {
	testCephFSFuseMount(t)
}
