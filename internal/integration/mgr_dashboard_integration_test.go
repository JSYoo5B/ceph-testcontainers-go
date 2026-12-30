package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

func TestDashboardOwnedHTTPS(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			// A bridge-mode manager publishes the Dashboard port for the
			// host-side consumer.
			opts := []testcontainers.ContainerCustomizer{ceph.WithManagerPorts(8443)}
			if mode.Host {
				opts = []testcontainers.ContainerCustomizer{ceph.WithHostNetwork()}
			}
			testDashboardOwnedHTTPS(t, opts...)
		})
	}
}

func TestDashboardStoredCertificate(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			var opts []testcontainers.ContainerCustomizer
			if mode.Host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			testDashboardStoredCertificate(t, opts...)
		})
	}
}

func TestDashboardEssentialMGRRefused(t *testing.T) {
	testgate.Docker(t)
	testDashboardEssentialMGRRefused(t)
}

func TestDashboardRGWGateway(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			if mode.Host {
				t.Run("plain", func(t *testing.T) { testDashboardRGWGateway(t, true, false) })
				t.Run("tls", func(t *testing.T) { testDashboardRGWGateway(t, true, true) })
				return
			}
			testDashboardRGWGateway(t, false, true)
		})
	}
}
