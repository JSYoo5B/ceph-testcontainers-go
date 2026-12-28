package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestMGRRuntimeRestoration checks the running managers, not only the stored
// state, after configuration and module membership restorations.
func TestMGRRuntimeRestoration(t *testing.T) {
	testgate.Docker(t)
	testMGRRuntimeRestoration(t)
}
