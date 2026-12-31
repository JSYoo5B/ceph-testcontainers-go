//go:build ceph_bug_68853

package mirror

// daemonArgs is what the fixture adds to the command of a cephfs-mirror
// daemon on the compatibility path of Ceph Tracker 68853.
//
// An affected daemon closes the descriptor of a directory twice. Between the
// two calls another synchronization thread of the daemon can get the same
// number for a file that it copies, and the second call closes that file. The
// daemon can then report the snapshot as synced although the destination file
// is empty. One thread opens nothing between the two calls.
var daemonArgs = []string{"--cephfs-mirror-max-concurrent-directory-syncs", "1"}
