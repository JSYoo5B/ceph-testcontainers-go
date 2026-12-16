//go:build ceph_bug_74579

package multisite

// The affected forwarder signs the original body hash but then sends
// UNSIGNED-PAYLOAD. Select its outgoing signer independently of the CLI.
const forwardV2 = true
