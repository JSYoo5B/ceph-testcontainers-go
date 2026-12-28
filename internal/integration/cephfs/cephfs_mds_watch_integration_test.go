package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The active MDS is SIGKILLed after the watch baseline; the watched takeover
// starts a fresh client session that must find the data written before the
// fault, and the watched return of the killed daemon as a standby precedes
// WaitReady and a third client session.
func TestCephFSMDSWatchReportsTakeoverAndRestoredStandby(t *testing.T) {
	testgate.Docker(t)
	testCephFSMDSWatch(t)
}
