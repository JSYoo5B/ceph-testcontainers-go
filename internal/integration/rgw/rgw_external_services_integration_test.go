package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRGWWebIdentity(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "RGW selection of a signing key by its registered thumbprint", "18.2.8")
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) { testWebIdentity(t, mode.Host) })
	}
}

func TestRGWBrokerNotifications(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) { testBrokerNotifications(t, mode.Host) })
	}
}
