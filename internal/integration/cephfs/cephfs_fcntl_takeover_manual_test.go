package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Two existing FUSE mounts and POSIX record-lock descriptors survive one
// rank-0 standby takeover. The contender must still observe the first
// holder's overlapping write lock before the holder makes another request.
func TestCephFSFcntlStandbyTakeover(t *testing.T) {
	testgate.Manual(t)
	testCephFSFcntlStandbyTakeover(t)
}
