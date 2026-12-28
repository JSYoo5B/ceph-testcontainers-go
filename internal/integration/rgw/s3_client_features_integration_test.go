package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRGWS3ClientFeatures(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) { runRGWS3ClientFeatures(t, host) })
	}
}
