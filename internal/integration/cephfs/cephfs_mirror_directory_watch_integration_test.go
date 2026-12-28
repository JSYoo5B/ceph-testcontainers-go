package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The watch of one mirrored directory advances the test: each source
// checkpoint and the receiver's loss are acted on when the watch reports
// them, and the destination bytes are verified independently of the watch.
func TestMultiClusterCephFSMirrorDirectoryWatch(t *testing.T) {
	testgate.Docker(t)
	runCephFSMirrorDirectoryWatch(t)
}
