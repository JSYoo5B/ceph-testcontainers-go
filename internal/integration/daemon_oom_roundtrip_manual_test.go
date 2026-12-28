package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestDaemonMemoryFiniteRoundtrip qualifies the reversible prerequisite alone.
func TestDaemonMemoryFiniteRoundtrip(t *testing.T) {
	testgate.Manual(t)
	testDaemonMemoryQualification(t, false)
}
