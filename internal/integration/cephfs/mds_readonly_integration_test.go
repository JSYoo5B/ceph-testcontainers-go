package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The owned active MDS is forced read-only through MDS.ForceReadOnly: a fresh
// client still reads the seeded bytes and its write fails with EROFS. The
// daemon is then replaced by the owned standby, WaitReplaced reports the new
// GID on rank 0, and a newly mounted client reads the same bytes and writes.
func TestCephFSMDSReadOnlyFaultAndReplacement(t *testing.T) {
	testgate.Docker(t)
	testCephFSMDSReadOnlyFault(t)
}
