package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestAuthCiphersAndTicketLifetimes(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	image, imageOpts := harness.IntegrationImages(t)
	runAuthCiphers(t, image, imageOpts, false)
}

// TestAuthCiphersWithoutKeyTypeOption runs the negative control image, the
// official Tentacle 20.2.3 image, for every role, independently of the
// release under test. It fails when that image has key type support.
func TestAuthCiphersWithoutKeyTypeOption(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	runAuthCiphers(t, tentacleWithoutKeyTypes, nil, true)
}
