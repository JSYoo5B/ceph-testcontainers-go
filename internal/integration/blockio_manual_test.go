package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// These tests inject faults below an OSD. The engine kernel needs loop devices and device-mapper with the linear and
// error targets, and delay when CEPH_TEST_BLOCKIO_REQUIRE_DELAY is set. No test
// loads a module.

func TestBlockIOMainDeviceRecovery(t *testing.T) {
	testgate.Manual(t)
	testBlockIOMainDeviceRecovery(t)
}

func TestBlockIOReleaseAfterFailedAttach(t *testing.T) {
	testgate.Manual(t)
	testBlockIOReleaseAfterFailedAttach(t)
}
