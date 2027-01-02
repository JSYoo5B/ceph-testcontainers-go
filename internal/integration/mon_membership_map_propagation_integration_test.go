package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Each daemon's own admin socket shows which OSDMap and MonMap epoch it holds
// after a pool creation and a MON addition and removal.
func TestMapPropagationReceipt(t *testing.T) {
	testgate.Docker(t)
	testMapPropagationReceipt(t)
}
