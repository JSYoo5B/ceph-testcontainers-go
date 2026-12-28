package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestStretchModeSiteOutage(t *testing.T) {
	testgate.Docker(t)
	testStretchModeSiteOutage(t)
}

func TestStretchModeTopologyChanges(t *testing.T) {
	testgate.Docker(t)
	testStretchModeTopologyChanges(t)
}
