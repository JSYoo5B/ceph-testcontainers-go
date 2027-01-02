package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestDaemonMemoryQualification keeps the experimental OOM admission strict.
// It reads /proc and the cgroup of a container from the test process, so it runs
// on the engine host, with cgroup v2.
func TestDaemonMemoryQualification(t *testing.T) {
	testgate.Manual(t)
	testDaemonMemoryQualification(t, true)
}
