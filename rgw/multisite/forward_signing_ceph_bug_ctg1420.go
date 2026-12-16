//go:build ceph_bug_ctg1420

package multisite

// The affected forwarder signs the original body hash but then sends
// UNSIGNED-PAYLOAD. Select its outgoing signer independently of the CLI.
const forwardV2 = true
