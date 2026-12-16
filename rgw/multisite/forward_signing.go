//go:build !ceph_bug_ctg1420

package multisite

// Leave the gateway client on the native signing path.
const forwardV2 = false
