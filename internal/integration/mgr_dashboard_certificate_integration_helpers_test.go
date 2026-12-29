package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/dashboard"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// presentedCertificateScript prints the SHA-256 fingerprint of the certificate
// that a listener presents, or nothing when no TLS handshake completes.
const presentedCertificateScript = `import hashlib, socket, ssl, sys
ctx = ssl._create_unverified_context()
try:
    with socket.create_connection((sys.argv[1], int(sys.argv[2])), 5) as sock:
        with ctx.wrap_socket(sock) as tls:
            print(hashlib.sha256(tls.getpeercert(binary_form=True)).hexdigest())
except OSError:
    pass
`

// dashboardFingerprint is the fingerprint of the first certificate in material.
func dashboardFingerprint(t *testing.T, material dashboard.TLSConfig) string {
	t.Helper()
	block, _ := pem.Decode(material.CertificatePEM)
	if block == nil {
		t.Fatal("no PEM certificate")
	}
	sum := sha256.Sum256(block.Bytes)
	return hex.EncodeToString(sum[:])
}

// dashboardListeners are the listener addresses of the managers a and b.
func dashboardListeners(t *testing.T, ctx context.Context, cluster *ceph.Container) []string {
	t.Helper()
	facts := harness.StaticFacts(cluster)
	base := "https://" + net.JoinHostPort(facts.PublicAddress, "8443")
	return []string{standbyURL(t, ctx, cluster, base, "a"), standbyURL(t, ctx, cluster, base, "b")}
}

func presentedCertificate(t *testing.T, ctx context.Context, client testcontainers.Container, listener string) string {
	t.Helper()
	parsed, err := url.Parse(listener)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(harness.ExecOutput(t, ctx, client, "python3", "-I", "-c", presentedCertificateScript, parsed.Hostname(), parsed.Port()))
}

// waitPresented waits until every listener presents the certificate with the
// fingerprint want; an empty want means that no listener answers.
func waitPresented(t *testing.T, ctx context.Context, client testcontainers.Container, listeners []string, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		got := make([]string, len(listeners))
		for i, listener := range listeners {
			got[i] = presentedCertificate(t, ctx, client, listener)
		}
		if !slices.ContainsFunc(got, func(fingerprint string) bool { return fingerprint != want }) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("listeners %v present %q, want %q on each", listeners, got, want)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitDashboardManagers waits until both managers are registered, neither of
// them still with a daemon ID in replaced, and returns their daemon IDs.
func waitDashboardManagers(t *testing.T, ctx context.Context, cluster *ceph.Container, replaced []uint64) []uint64 {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
		if err == nil && status.Available && len(status.Standbys) == 1 {
			gids := []uint64{status.ActiveGID, status.Standbys[0].GID}
			slices.Sort(gids)
			if !slices.ContainsFunc(gids, func(gid uint64) bool { return slices.Contains(replaced, gid) }) {
				return gids
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no manager pair without the daemon IDs %v: %+v %v", replaced, status, err)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitDashboardService waits until the MGR map advertises the dashboard
// service, or no longer does. The active manager reports its services to the
// map after its listener answers, so the listener alone does not show it.
func waitDashboardService(t *testing.T, ctx context.Context, cluster *ceph.Container, want bool) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		services, err := harness.ObserveCluster(cluster).ManagerServices(ctx)
		_, found := services["dashboard"]
		if err == nil && found == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the MGR map advertises the dashboard service: %t, want %t (%v)", found, want, err)
		}
		time.Sleep(time.Second)
	}
}

// testDashboardStoredCertificate starts and restores the Dashboard over each
// combination of an enabled module and a stored certificate. It reads the
// certificate of the active and the standby listener directly.
func testDashboardStoredCertificate(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	cluster, client := startOfficialMGRCluster(t, ctx, 2, opts...)
	if harness.StaticFacts(cluster).UsesHostNetwork {
		// Managers on one host cannot share the default port, so a caller
		// that enabled the module itself also chose the ports.
		for _, name := range []string{"a", "b"} {
			harness.MustCeph(t, ctx, cluster, "config", "set", "mgr", "mgr/dashboard/"+name+"/ssl_server_port", strconv.Itoa(freeDashboardPort(t)))
		}
	}
	ca := newDashboardCA(t)
	prior, material := ca.leaf(t, 11), ca.leaf(t, 12)
	consumer := newDashboardConsumer(t, ctx, client, ca)
	for _, test := range []struct {
		name            string
		enabled, stored bool
	}{
		{name: "disabled-absent"},
		{name: "disabled-stored", stored: true},
		{name: "enabled-absent", enabled: true},
		{name: "enabled-stored", enabled: true, stored: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			priorListeners := dashboardListeners(t, ctx, cluster)
			// Registered before the Dashboard, so it runs after its Restore.
			t.Cleanup(func() {
				harness.MustCeph(t, ctx, cluster, "mgr", "module", "disable", "dashboard")
				waitPresented(t, ctx, client, priorListeners, "")
				harness.MustCeph(t, ctx, cluster, "config-key", "rm", "mgr/dashboard/crt")
				harness.MustCeph(t, ctx, cluster, "config-key", "rm", "mgr/dashboard/key")
				waitDashboardManagers(t, ctx, cluster, nil)
			})
			if test.stored {
				runDashboardCommand(t, ctx, cluster, prior.CertificatePEM, "config-key", "set", "mgr/dashboard/crt", "-i", "-")
				runDashboardCommand(t, ctx, cluster, prior.PrivateKeyPEM, "config-key", "set", "mgr/dashboard/key", "-i", "-")
			}
			gids := waitDashboardManagers(t, ctx, cluster, nil)
			want := ""
			if test.enabled {
				harness.MustCeph(t, ctx, cluster, "mgr", "module", "enable", "dashboard")
				// A membership change restarts every manager.
				gids = waitDashboardManagers(t, ctx, cluster, gids)
				if test.stored {
					want = dashboardFingerprint(t, prior)
				}
			}
			waitPresented(t, ctx, client, priorListeners, want)
			waitDashboardService(t, ctx, cluster, want != "")
			before := readDashboardState(t, ctx, cluster)

			checkManagerListenerCleanup(t, ctx, cluster, "dashboard")
			startCtx, startCancel := context.WithTimeout(ctx, 2*time.Minute)
			defer startCancel()
			started := time.Now()
			d, err := dashboard.Start(startCtx, cluster, dashboard.Config{TLS: material})
			if d != nil {
				restoreDashboardOnCleanup(t, d)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("DASHBOARD %s started in %s", test.name, time.Since(started).Round(time.Second))
			waitPresented(t, ctx, client, dashboardListeners(t, ctx, cluster), dashboardFingerprint(t, material))
			if test.enabled && !test.stored {
				if after := waitDashboardManagers(t, ctx, cluster, nil); !slices.Equal(after, gids) {
					t.Fatalf("Start restarted the managers without a stored certificate: %v, before %v", after, gids)
				}
			}
			endpoint, err := d.Endpoint(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !test.enabled && !test.stored && !harness.StaticFacts(cluster).UsesHostNetwork {
				got, err := d.HostEndpointStatus(ctx)
				if !errors.Is(err, ceph.ErrInvalidRequest) || got != (dashboard.EndpointStatus{}) {
					t.Fatalf("unpublished bridge listener: %+v, %v", got, err)
				}
			}
			username, password := d.Credentials()
			consumer.login(t, ctx, endpoint, username, password, 201)

			if err := d.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			waitPresented(t, ctx, client, priorListeners, want)
			if test.enabled && !test.stored {
				// The restarted module rereads its configuration every 5
				// seconds while it waits for a certificate.
				time.Sleep(10 * time.Second)
				waitPresented(t, ctx, client, priorListeners, want)
			}
			if test.stored {
				for key, value := range map[string][]byte{"mgr/dashboard/crt": prior.CertificatePEM, "mgr/dashboard/key": prior.PrivateKeyPEM} {
					if got := harness.MustCeph(t, ctx, cluster, "config-key", "get", key); !bytes.Equal(bytes.TrimSpace(got), bytes.TrimSpace(value)) {
						t.Fatalf("%s does not hold its value from before Start", key)
					}
				}
			}
			waitDashboardService(t, ctx, cluster, want != "")
			after := readDashboardState(t, ctx, cluster)
			moduleRecord := func(key string) bool {
				return key == "mgr/dashboard/accessdb_v2" || key == "mgr/dashboard/jwt_secret"
			}
			beforeKeys, afterKeys := slices.DeleteFunc(before.ConfigKeys, moduleRecord), slices.DeleteFunc(after.ConfigKeys, moduleRecord)
			if after.Enabled != before.Enabled || after.Service != before.Service || !slices.Equal(after.Options, before.Options) || !slices.Equal(afterKeys, beforeKeys) {
				t.Fatalf("after Restore %+v, before Start %+v", after, before)
			}
			t.Logf("DASHBOARD %s restored: both listeners present %q", test.name, want)
		})
	}
}

// freeDashboardPort returns a TCP port that was free on the host.
func freeDashboardPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port
}
