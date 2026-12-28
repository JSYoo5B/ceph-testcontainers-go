package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestCephFSCloneWatchReportsCancellationAndCompletion(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testCephFSCloneWatch(t)
}
