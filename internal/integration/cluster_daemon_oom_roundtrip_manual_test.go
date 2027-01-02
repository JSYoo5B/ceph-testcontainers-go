package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestDaemonMemoryFiniteRoundtrip qualifies the reversible prerequisite alone.
// It runs on the engine host, with cgroup v2.
func TestDaemonMemoryFiniteRoundtrip(t *testing.T) {
	testgate.Manual(t)
	testDaemonMemoryQualification(t, false)
}
