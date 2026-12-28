package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestClockOffsetMonitors offsets the wall clock of a follower and of the
// leader MON by plus and minus two seconds through fault.ApplyClockOffset,
// and requires MON_CLOCK_SKEW to appear and clear in the same processes,
// with the quorum kept, CLOCK_MONOTONIC unchanged and a held lease restored
// by Terminate.
func TestClockOffsetMonitors(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "the glibc 2.34 that the clock helper needs", "17.2.8", "18.2.4")
	testClockOffsetMonitors(t)
}

// TestClockOffsetUnarmedMonitor checks that a cluster without ClockConfig
// starts its MON without the interposer and refuses an offset.
func TestClockOffsetUnarmedMonitor(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "the glibc 2.34 that the clock helper needs", "17.2.8", "18.2.4")
	testClockOffsetUnarmed(t)
}
