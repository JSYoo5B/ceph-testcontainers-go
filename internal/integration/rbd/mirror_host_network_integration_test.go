package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Host-mode federation reuses the complete bridge-mode native mirror and
// backup assertions. Each cluster retains its own FSID, credentials and data.
func TestHostNetworkMultiClusterRBDSnapshotMirror(t *testing.T) {
	testgate.Docker(t)
	runMultiClusterRBDSnapshotMirror(t, ceph.WithHostNetwork())
}
