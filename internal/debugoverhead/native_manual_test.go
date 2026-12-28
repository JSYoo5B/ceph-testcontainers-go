package debugoverhead_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestOSDDebugOverhead retains the explicit debug_osd measurement cohort.
func TestOSDDebugOverhead(t *testing.T) {
	testgate.Manual(t)
	runDebugOverhead(t, "debug_osd")
}
