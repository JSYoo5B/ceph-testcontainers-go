package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The preflight says the same about the block I/O helper as the operation that
// uses it.
//
// The engine kernel needs loop devices and device-mapper with the linear and
// error targets, and delay when CEPH_TEST_BLOCKIO_REQUIRE_DELAY is set. No test
// loads a module.
func TestPreflightBlockIOMatchesOperation(t *testing.T) {
	testgate.Manual(t)
	testPreflightBlockIOMatchesOperation(t)
}
