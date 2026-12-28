package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestOSDMemStoreLegacyPlacement(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testOSDMemStoreLegacyPlacement(t)
}
