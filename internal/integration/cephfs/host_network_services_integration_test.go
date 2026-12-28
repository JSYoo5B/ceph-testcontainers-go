package cephfs_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkCephFSFilesystem(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testCephFSFilesystem(t, ceph.WithHostNetwork(), ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1<<30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
}
