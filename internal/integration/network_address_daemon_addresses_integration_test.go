package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestDaemonAddresses(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testDaemonAddresses(t, ceph.Run)
}

func TestHostNetworkDaemonAddresses(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	run := harness.RunAfterPreflight(t, ceph.Run, preflight.Images{Ceph: harness.EssentialImage(t)}, preflight.CapabilityHostNetwork)
	testDaemonAddresses(t, run, ceph.WithHostNetwork())
}
