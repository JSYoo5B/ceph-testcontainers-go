package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// An MDS of the older release starts on a filesystem that the newer release
// serves. Ceph decides whether the older one can become a standby and take the
// rank, and the test logs what it did. The fixture must return in time, refuse
// to replace a running MDS, keep the serving MDS usable, and own and remove
// every container.
func TestCephFSOlderMDSAfterNewer(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21", "19+21")
	testCephFSMDSOfOtherRelease(t, newer, older)
}

// An MDS of the newer release starts while the MONs, MGR and OSDs still run the
// older one, before the time that the upgrade order gives it. The checks are
// those of TestCephFSOlderMDSAfterNewer.
func TestCephFSNewerMDSUnderOlderMonitors(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	testCephFSMDSOfOtherRelease(t, older, newer)
}
