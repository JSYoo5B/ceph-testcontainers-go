package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestIPv6Listeners(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testAddressFamily(t, ceph.AddressIPv6)
}

func TestIPv4MappedIPv6Listeners(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testAddressFamily(t, ceph.AddressIPv4MappedIPv6)
}
