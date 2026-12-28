package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Removals sent back to back, and a removal right after an addition, while
// the source MGR's writes to its OSD take a second: each RemoveDirectory
// waits until the native policy is idle, so the MGR's mirroring module keeps
// answering and its policy drains. It needs the netem helper like
// TestCephFSClientMDSPathCut, and a bridge network.
func TestMultiClusterCephFSDirectoryRemovalSerialization(t *testing.T) {
	testgate.Docker(t)
	testCephFSDirectoryRemovalSerialization(t)
}
