//go:build !ceph_bug_74579

package multisite

// Leave the gateway client on the native signing path.
const forwardV2 = false
