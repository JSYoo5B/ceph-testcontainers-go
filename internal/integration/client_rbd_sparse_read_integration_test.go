package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The rbd CLI exports an image with two written extents through librbd,
// which reads each data object with CEPH_OSD_OP_SPARSE_READ. Each request,
// the OSD's reply and the client's receipt join on tid, object and range; a
// written object returns only its extent and the extent map, an absent one
// -ENOENT, and the export equals the written image.
func TestRBDSparseReadReceipt(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRBDSparseReadReceipt(t)
}
