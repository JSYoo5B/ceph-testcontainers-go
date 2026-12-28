package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Fresh bridge/host fixtures verify MON/MGR bootstrap with no storage launches,
// followed by explicit storage provisioning. A separate partial first Add uses
// a generated-host/root collision to exercise existing registered ownership.
func TestNoInitialOSDTopology(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		if !t.Run(name, func(t *testing.T) {
			if !t.Run("bootstrap-and-storage", func(t *testing.T) { runNoInitialOSDStorage(t, host) }) {
				return
			}
			t.Run("partial-first-add-cleanup", func(t *testing.T) { runNoInitialOSDPartial(t, host) })
		}) {
			return
		}
	}
}
