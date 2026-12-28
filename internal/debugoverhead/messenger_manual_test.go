package debugoverhead_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestOSDMessengerDebugOverhead measures one OSD's debug_ms operation windows.
// It is an explicit optional cohort, separate from debug_osd and required CI.
func TestOSDMessengerDebugOverhead(t *testing.T) {
	testgate.Manual(t)
	runDebugOverhead(t, "debug_ms")
}
