package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The only MDS of another filesystem is dead and no standby can replace it. The
// MON keeps its row and, on some releases, clears its affinity when a
// filesystem is removed; Remove returns although no beacon will restore it.
func TestCephFSRemovalWithDeadSurvivor(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "MON isolation of standbys between filesystems", "18.2.4")
	harness.ParallelWhenEnabled(t)
	testCephFSRemovalWithDeadSurvivor(t)
}
