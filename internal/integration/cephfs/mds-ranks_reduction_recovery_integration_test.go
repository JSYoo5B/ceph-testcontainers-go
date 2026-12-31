package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The MON lists the rank that a reduction of the active MDSs retired as
// stopped for good. A dead daemon is still retired with RemoveStopped, and
// still replaced with StartReplacement, after that.
func TestMDSRecoveryAfterReduction(t *testing.T) {
	testgate.Docker(t)
	testMDSRecoveryAfterReduction(t)
}
