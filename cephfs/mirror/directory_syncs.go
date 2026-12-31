//go:build !ceph_bug_68853

package mirror

// daemonArgs is what the fixture adds to the command of a cephfs-mirror
// daemon. The ordinary build adds nothing: a daemon synchronizes as many
// directories at once as its release does by default.
var daemonArgs []string
