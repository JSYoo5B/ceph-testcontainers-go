package dashboard

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

func endpointFixture(host bool, url, leaf string) (*Dashboard, *observationCLI) {
	f := &observationCLI{
		restoreCLI: &restoreCLI{keys: map[string]string{}},
		active:     "a", gid: 7, available: true, url: url,
		arrived: make(chan struct{}, 8), release: make(chan struct{}),
	}
	close(f.release)
	cluster := testhelper.TestCluster(f, testhelper.TestConfig{HostNetwork: host, StartupTimeout: 15 * time.Second})
	return &Dashboard{&state{cluster: cluster, registry: &registry{}, username: "tester", password: probePassword, leaf: leaf, endpointRetry: endpointRetryInterval}}, f
}

func TestEndpointStatusRejectsMixedProbe(t *testing.T) {
	for name, change := range map[string]func(*observationCLI, *probeReport){
		"generation":      func(f *observationCLI, _ *probeReport) { f.gid++ },
		"advertisement":   func(f *observationCLI, _ *probeReport) { f.url += "changed" },
		"unavailable":     func(f *observationCLI, _ *probeReport) { f.available = false },
		"withdrawn":       func(f *observationCLI, _ *probeReport) { f.url = "" },
		"redirect":        func(_ *observationCLI, r *probeReport) { r.Rejected.Status = 303 },
		"other responder": func(_ *observationCLI, r *probeReport) { r.Results[0].Body = `{"mgr_id":"b"}` },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, f := endpointFixture(false, "https://dashboard.test:8443/", "leaf")
				f.onLogin = func(r *probeReport) { change(f, r) }
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				got, err := d.EndpointStatus(ctx)
				if !errors.Is(err, context.DeadlineExceeded) || got != (EndpointStatus{}) || len(f.arrived) != 1 {
					t.Fatalf("expired attempt returned %+v, %v, probes %d", got, err, len(f.arrived))
				}
			})
		})
	}
}

func TestEndpointStatusRequiresIdentityBeforeLogin(t *testing.T) {
	for _, change := range []func(*observationCLI){
		func(f *observationCLI) { f.gid = 0 },
		func(f *observationCLI) { f.serviceOverride = "https://other.test:8443/" },
		func(f *observationCLI) { f.active = "" },
		func(f *observationCLI) { f.url = "https://user:pass@dashboard.test/" },
		func(f *observationCLI) { f.url = "http://dashboard.test/" },
	} {
		d, f := endpointFixture(false, "https://dashboard.test:8443/", "leaf")
		change(f)
		observer, err := ceph.Observe(d.cluster)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := d.probeActive(t.Context(), observer); err == nil || len(f.arrived) != 0 {
			t.Fatalf("unsafe listener admitted: %v, probes %d", err, len(f.arrived))
		}
	}
}

func TestEndpointStatusContainerOnly(t *testing.T) {
	const url = "https://dashboard.test:8443/"
	d, f := endpointFixture(false, url, "leaf")
	got, err := d.EndpointStatus(t.Context())
	if err != nil || got != (EndpointStatus{ActiveName: "a", ActiveGID: 7, AdvertisedURL: url}) || len(f.arrived) != 1 {
		t.Fatalf("container-only observation: %+v, %v, probes %d", got, err, len(f.arrived))
	}
	if got, err := d.HostEndpointStatus(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || got != (EndpointStatus{}) {
		t.Fatalf("without host publication: %+v, %v", got, err)
	}
}

// Change only the advertisement during login, then only the GID during
// the next host TLS handshake. Only the third attempt is stable.
func TestHostEndpointStatusRetriesWholeAttempt(t *testing.T) {
	cert, leaf := probeCertificate(t)
	server := httptest.NewUnstartedServer(nil)
	d, f := endpointFixture(true, "https://old.test:8443/", leaf)
	// The TLS server needs a real socket, so the two pauses between the three
	// attempts pass in real time.
	d.endpointRetry = time.Millisecond
	server.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		f.mu.Lock()
		f.gid = 9
		f.mu.Unlock()
		return &tls.Config{Certificates: []tls.Certificate{cert}}, nil
	}}
	server.StartTLS()
	defer server.Close()
	f.onLogin = func(*probeReport) { f.url = server.URL }
	got, err := d.HostEndpointStatus(t.Context())
	if err != nil || got != (EndpointStatus{ActiveName: "a", ActiveGID: 9, AdvertisedURL: server.URL, HostURL: server.URL}) || len(f.arrived) != 3 {
		t.Fatalf("stable retry: %+v, %v, probes %d", got, err, len(f.arrived))
	}
}

func TestHostEndpointStatusCancellationDuringTLS(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cert, leaf := probeCertificate(t)
	server := httptest.NewUnstartedServer(nil)
	server.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		cancel()
		return &tls.Config{Certificates: []tls.Certificate{cert}}, nil
	}}
	server.StartTLS()
	defer server.Close()
	d, f := endpointFixture(true, server.URL, leaf)
	got, err := d.HostEndpointStatus(ctx)
	if !errors.Is(err, context.Canceled) || got != (EndpointStatus{}) || len(f.arrived) != 1 {
		t.Fatalf("canceled TLS check: %+v, %v, probes %d", got, err, len(f.arrived))
	}
}

// Native MgrMap::dump emits a module key for each force-disabled module.
// Keep the repeated keys in raw JSON so a map cannot collapse them.
func TestEndpointStatusForceDisabledModules(t *testing.T) {
	const url = "https://dashboard.test:8443/"
	for _, disabled := range []string{`{"module":"balancer"}`, `{"module":"balancer","module":"status"}`} {
		synctest.Test(t, func(t *testing.T) {
			d, f := endpointFixture(false, url, "leaf")
			f.mapOverride = `{"epoch":10,"available":true,"active_name":"a","active_gid":7,"standbys":[],
				"force_disabled_modules":` + disabled + `,"services":{"dashboard":"` + url + `"}}`
			want := EndpointStatus{ActiveName: "a", ActiveGID: 7, AdvertisedURL: url}
			if got, err := d.EndpointStatus(t.Context()); err != nil || got != want {
				t.Fatalf("force_disabled_modules %s: %+v, %v", disabled, got, err)
			}
			if got, err := d.Endpoint(t.Context()); err != nil || got != url {
				t.Fatalf("force_disabled_modules %s: %q, %v", disabled, got, err)
			}
		})
	}
}

func TestDashboardMapRejectsAmbiguousListener(t *testing.T) {
	const prefix = `{"force_disabled_modules":{"module":"balancer","module":"status"},`
	const active = `"available":true,"active_name":"a","active_gid":7,`
	const service = `"services":{"dashboard":"https://dashboard.test:8443/"}`
	for _, fields := range []string{
		`"available":false,` + active + service,
		`"active_name":"b",` + active + service,
		`"active_gid":8,` + active + service,
		`"ACTIVE_GID":7,` + active + service,
		`"services":{},` + active + service,
		active + `"services":{"dashboard":"https://other.test/","dashboard":"https://dashboard.test:8443/"}`,
		active + `"services":{"Dashboard":"https://dashboard.test:8443/"}`,
		active + `"services":{"dashboard":null}`,
		active + service + `} {`,
	} {
		d, f := endpointFixture(false, "https://dashboard.test:8443/", "leaf")
		f.mapOverride = prefix + fields + "}"
		if got, err := d.activeListener(t.Context()); err == nil || got != (EndpointStatus{}) {
			t.Errorf("accepted %s: %+v, %v", fields, got, err)
		}
	}
}
