//go:build !ceph_bug_68853

package mirror

// wantDaemonArgs is what the ordinary build may add to a daemon: nothing.
var wantDaemonArgs []string
