package rgw

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// A reservation serves one gateway: the start that takes it, or a release.
// A release after the start does not free the port the gateway now binds.
func TestRGWHostPortReservationIsUsedOnce(t *testing.T) {
	releases := 0
	release := func(context.Context) error { releases++; return nil }
	taken := &hostPortReservation{ports: []int{40001}, release: release}
	ports, got, err := taken.take()
	if err != nil || len(ports) != 1 || ports[0] != 40001 || got == nil {
		t.Fatalf("first take: %v %v", ports, err)
	}
	if _, _, err := taken.take(); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("second take: %v", err)
	}
	if err := taken.releaseUnused(t.Context()); err != nil || releases != 0 {
		t.Fatalf("release after a take: %v, %d releases", err, releases)
	}
	unused := &hostPortReservation{ports: []int{40002}, release: release}
	if err := unused.releaseUnused(t.Context()); err != nil || releases != 1 {
		t.Fatalf("release: %v, %d releases", err, releases)
	}
	if err := unused.releaseUnused(t.Context()); err != nil || releases != 1 {
		t.Fatalf("second release: %v, %d releases", err, releases)
	}
	if _, _, err := unused.take(); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("take of a released reservation: %v", err)
	}
}

// A reserved port is refused before any container exists when the cluster
// is not on the host network, for a TLS gateway that would need a second
// port, and when another start already took it.
func TestRGWReservedPortStartRefusesBeforeCreatingAnything(t *testing.T) {
	bridge := testCluster(nil, testhelper.TestConfig{StartupTimeout: time.Second}, nil)
	host := testCluster(nil, testhelper.TestConfig{StartupTimeout: time.Second, HostNetwork: true, PublicAddress: "127.0.0.1"}, nil)
	noRelease := func(context.Context) error { t.Error("a refused start released the port"); return nil }
	for _, tc := range []struct {
		name    string
		cluster *ceph.Container
		config  Config
		used    bool
	}{
		{"bridge", bridge, Config{Name: "z"}, false},
		{"tls", host, Config{Name: "z", TLS: &TLSConfig{}}, false},
		{"used", host, Config{Name: "z"}, true},
	} {
		reserved := &hostPortReservation{ports: []int{40003}, release: noRelease, used: tc.used}
		started, err := startNamedDaemon(t.Context(), tc.cluster, testFacts(t, tc.cluster), tc.config, nil, reserved)
		if started.container != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v %v", tc.name, started.container, err)
		}
	}
}

// A failed host-port attempt keeps the ports it was made on, for the partial
// gateway that the caller returns, and frees their reservation.
func TestRGWHostAttemptKeepsItsPortsOnFailure(t *testing.T) {
	// Without an rgw image the service is refused before Docker is reached.
	cluster := testCluster(nil, testhelper.TestConfig{StartupTimeout: time.Second, HostNetwork: true, PublicAddress: "127.0.0.1"}, nil)
	releases := 0
	release := func(context.Context) error { releases++; return nil }
	material := &TLSConfig{}
	started, err := startHostAttempt(t.Context(), cluster, testFacts(t, cluster), Config{Name: "z", TLS: material}, newTLSListener(material), []int{40004, 40005}, release)
	if err == nil || started.conflict || started.container != nil || started.ports != (gwbase.Ports{HTTP: 40004, TLS: 40005}) || releases != 1 {
		t.Fatalf("failed attempt: %+v, %d releases, %v", started, releases, err)
	}
}
