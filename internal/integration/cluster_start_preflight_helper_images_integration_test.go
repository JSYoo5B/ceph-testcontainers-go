package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// An image that lacks one tool of its contract is refused by the preflight and by
// the operation that starts it. Nothing here opens a block device.
func TestPreflightHelperImageContracts(t *testing.T) {
	testgate.Docker(t)
	testPreflightHelperImageContracts(t)
}
