package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Two live libcephfs clients with client metrics enabled open one file. The
// active MDS's per-client counters show both rank rows at zero before the
// work gate; after only the writer's acknowledged write and fsync, the
// writer's row covers the acknowledged bytes while the idle client's row
// stays at zero. A third client reads the exact bytes back. The verdict is
// the Docker-free counter-window judge's.
func TestCephFSClientMetrics(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "per-client MDS metric counters", "18.2.4")
	harness.ParallelWhenEnabled(t)
	testCephFSClientMetrics(t)
}
