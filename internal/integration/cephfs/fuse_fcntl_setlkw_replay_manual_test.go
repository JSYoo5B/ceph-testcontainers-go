package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A POSIX record lock blocked in F_SETLKW is replayed across an MDS standby
// takeover: the contender's request waits in the active MDS, survives the
// failover still waiting on the new MDS, and is granted only after the
// holder unlocks. See testCephFSFcntlSetlkwReplay.
//
// The client containers need /dev/fuse, CAP_SYS_ADMIN and apparmor=unconfined,
// which a rootful engine whose kernel has FUSE allows.
func TestCephFSFcntlSetlkwReplay(t *testing.T) {
	testgate.Manual(t)
	testCephFSFcntlSetlkwReplay(t)
}
