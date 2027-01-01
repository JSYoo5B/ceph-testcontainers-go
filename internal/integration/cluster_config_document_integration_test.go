package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestFixtureConfig(t *testing.T) {
	testgate.Docker(t)
	testFixtureConfig(t)
}

func TestFixtureConfigPartial(t *testing.T) {
	testgate.Docker(t)
	testFixtureConfigPartial(t)
}

func TestFixtureConfigStretch(t *testing.T) {
	testgate.Docker(t)
	testDocumentStretch(t)
}

func TestFixtureConfigRegions(t *testing.T) {
	testgate.Docker(t)
	testDocumentRegions(t)
}
