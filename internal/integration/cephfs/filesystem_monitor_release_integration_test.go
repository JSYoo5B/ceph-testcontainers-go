package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A cluster starts with Squid MONs, and every MON is replaced with the run's
// release. Two filesystems created afterwards get the settings of that
// release, although the recorded release of the cluster stays Squid.
func TestCephFSStartAfterMonitorReleaseChange(t *testing.T) {
	testgate.Docker(t)
	testCephFSStartAfterMonitorReleaseChange(t)
}
