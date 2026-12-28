package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestDaemonMemoryQualification keeps the experimental OOM admission strict.
func TestDaemonMemoryQualification(t *testing.T) {
	testgate.Manual(t)
	testDaemonMemoryQualification(t, true)
}
