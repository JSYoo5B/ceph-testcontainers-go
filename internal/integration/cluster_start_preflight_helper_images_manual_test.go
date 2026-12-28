package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestPreflightHelperImageContracts(t *testing.T) {
	testgate.Manual(t)
	testPreflightHelperImageContracts(t)
}
