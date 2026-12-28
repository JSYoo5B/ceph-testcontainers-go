package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestPausedClientOSDMapCatchUp(t *testing.T) {
	testgate.Docker(t)
	testPausedClientOSDMapCatchUp(t)
}
