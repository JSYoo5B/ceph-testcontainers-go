// The ceph-fuse client containers need /dev/fuse, CAP_SYS_ADMIN and
// apparmor=unconfined, which a rootful engine whose kernel has FUSE allows.
// GitHub-hosted runners do, so Periodic runs this manual test.

package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A path-restricted CephX identity mounts its directory with ceph-fuse in
// client containers that get /dev/fuse, CAP_SYS_ADMIN and an unconfined
// AppArmor profile; smaller settings are refused with a typed reason before
// any mount. Bytes written through the mount are read back through
// libcephfs, two mounts contend for one POSIX record lock that the MDS holds
// waiting, and a killed, an unmounted and a cancelled ceph-fuse leave no
// mount, process, session or container behind once cleaned up.
func TestCephFSFuseMount(t *testing.T) {
	testgate.Manual(t)
	testCephFSFuseMount(t)
}
