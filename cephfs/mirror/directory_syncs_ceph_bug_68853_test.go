//go:build ceph_bug_68853

package mirror

// wantDaemonArgs is what the compatibility build must add to a daemon.
var wantDaemonArgs = []string{"--cephfs-mirror-max-concurrent-directory-syncs", "1"}
