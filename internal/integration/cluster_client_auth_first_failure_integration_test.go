package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// After one rotating-key wipe, a tested authentication that the MONs refuse
// is kept as recorded while a bounded bundle of MON, MGR and control
// observations is collected around it.
func TestAuthFirstFailureBundle(t *testing.T) {
	testgate.Docker(t)
	testAuthFirstFailureBundle(t)
}
