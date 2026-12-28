package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A retained libcephfs client holds a directory open at debug_client 10
// while an independent administrator snapshots it. Its dump_cache, polled
// until it shows the snapshot, gates the read of its log, where the
// client_snap split operation and directory realm are matched to that cache
// observation containing the created snapshot's MDS ID.
func TestCephFSSnapMessages(t *testing.T) {
	testgate.Docker(t)
	testCephFSSnapMessages(t)
}
