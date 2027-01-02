package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestIPv6Listeners(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	run := harness.RunAfterPreflight(t, ceph.Run, preflight.Images{Ceph: harness.EssentialImage(t)}, preflight.CapabilityIPv6)
	testAddressFamily(t, run, ceph.AddressIPv6)
}

func TestIPv4MappedIPv6Listeners(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testAddressFamily(t, ceph.Run, ceph.AddressIPv4MappedIPv6)
}
