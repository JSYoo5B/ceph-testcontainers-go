package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Quincy before 17.2.4 cannot describe a subvolume group and does not name
// pending clones: the group calls refuse before a change there, and a clone
// in the default group works. Later releases create the group and list the
// clone.
func TestCephFSGroupSupportAndPendingClone(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testCephFSGroupSupportAndPendingClone(t)
}
