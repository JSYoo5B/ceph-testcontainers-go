package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A retained libcephfs client keeps a file open while an independent client
// snapshots the file's directory. The client's own dump_cache is parsed into
// a derived snapshot context; only when that context lists the new snapshot
// ID does the retained fd overwrite the file, and the snapshot and HEAD bytes
// are then checked. An incomplete or invalid observation fails the test
// without releasing the overwrite.
func TestCephFSLiveSnapRealmGate(t *testing.T) {
	testgate.Docker(t)
	testCephFSLiveSnapRealmGate(t)
}
