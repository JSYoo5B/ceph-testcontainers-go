package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestBlockIOMainDeviceRecovery(t *testing.T) {
	testgate.Manual(t)
	testBlockIOMainDeviceRecovery(t)
}

func TestBlockIOReleaseAfterFailedAttach(t *testing.T) {
	testgate.Manual(t)
	testBlockIOReleaseAfterFailedAttach(t)
}
