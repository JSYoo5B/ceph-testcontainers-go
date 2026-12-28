package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestECBelowKTemporaryUnavailability(t *testing.T) {
	testgate.Docker(t)
	testECBelowK(t)
}
