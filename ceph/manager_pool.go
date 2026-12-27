//go:build !ceph_bug_55304

package ceph

// The ordinary build leaves module database storage to Ceph.
const disableManagerPool = false
