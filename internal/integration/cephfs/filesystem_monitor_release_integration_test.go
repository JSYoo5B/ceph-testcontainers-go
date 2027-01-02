package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A cluster starts with Squid MONs, and every MON is replaced with one of
// the newer release. Two filesystems created afterwards get the settings of that
// release, although the recorded release of the cluster stays Squid.
func TestCephFSStartAfterMonitorReleaseChange(t *testing.T) {
	testgate.Docker(t)
	// From Tentacle on, fs new takes the rank counts itself.
	older, newer := harness.ReleasePair(t, "19+20", "19+21")
	testCephFSStartAfterMonitorReleaseChange(t, older, newer)
}
