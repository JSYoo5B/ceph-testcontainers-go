package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// When Remove of iso-a returns, iso-b's daemons carry its FSMap ID as
// affinity again; its active and standby-replay GIDs are unchanged unless the
// monitor cleared that affinity during the removal, in which case iso-b
// settles to the same topology; a fresh client reads its bytes.
func TestCephFSRemovalKeepsSurvivorAffinity(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "MON isolation of standbys between filesystems", "18.2.4")
	harness.ParallelWhenEnabled(t)
	testCephFSRemovalSurvivor(t)
}
