package dashboard

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	neturl "net/url"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/moby/moby/api/types/network"
)

// Endpoint returns the HTTPS URL of the active manager's Dashboard, as the
// MGR map advertises it, once that listener passed the readiness check: it
// presents the installed certificate on every connection of the check, it
// refuses an unauthenticated summary request, it accepts the account's
// password, and GET /api/summary with the session token is answered by the
// manager that the MGR map names active. The check compares the certificate
// of each connection before it sends a password or the session token, and
// sends nothing more after a mismatch. A standby answers with a redirect to
// the active manager, which the check refuses, so the call waits, within the
// cluster's startup timeout, until a failover settles. That timeout starts
// after admission. The initial state check waits behind AddGateway or
// Restore only while the caller's context is live. Concurrent observations
// can proceed together. Restore and link removal wait for admitted
// observations to finish.
//
// The URL is the one the MGR map advertises: in bridge mode the active
// manager's address on the cluster network, in host mode the cluster's
// public address and the manager's own port. A failover changes it; call
// Endpoint again after one. The check runs from the control container. A
// process on the Docker host of a bridge-mode cluster uses HostEndpoint.
//
//purpose:observation,handoff
func (d *Dashboard) Endpoint(ctx context.Context) (string, error) {
	status, err := d.EndpointStatus(ctx)
	return status.AdvertisedURL, err
}

// EndpointStatus identifies the active manager registration and advertised
// HTTPS URL of one successful readiness attempt. HostURL is empty unless
// HostEndpointStatus also verified the listener from the calling process.
// A snapshot cannot guarantee which manager will answer the next request.
type EndpointStatus struct {
	ActiveName    string
	ActiveGID     uint64
	AdvertisedURL string
	HostURL       string
}

// EndpointStatus runs the authenticated check of Endpoint without requiring
// published ports. The active name, nonzero GID and advertisement must agree
// across the check, and the summary must name that manager. It returns a
// zero value on error. A later call can observe another registration even
// when the URL stays the same.
//
//purpose:observation,handoff
func (d *Dashboard) EndpointStatus(ctx context.Context) (EndpointStatus, error) {
	return d.observeEndpoint(ctx, false)
}

func (d *Dashboard) observeEndpoint(ctx context.Context, host bool) (EndpointStatus, error) {
	if d == nil || d.state == nil {
		return EndpointStatus{}, servicehook.Invalid(errors.New("dashboard is unavailable"))
	}
	if err := d.mu.read(ctx); err != nil {
		return EndpointStatus{}, err
	}
	defer d.mu.RUnlock()
	if err := d.ready(ctx); err != nil {
		return EndpointStatus{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(d.cluster))
	defer cancel()
	return d.endpoint(ctx, host)
}

// ready requires the Dashboard lifetime lock.
func (s *state) ready(ctx context.Context) error {
	if s.restored {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "dashboard", Err: errors.New("the dashboard was restored")}
	}
	if err := clusterutil.LockMutex(ctx, &s.probesMu); err != nil {
		return err
	}
	defer s.probesMu.Unlock()
	if s.loginUncertain {
		return errLoginUnsettled
	}
	return nil
}

// endpoint keeps discovery, authentication and optional host verification
// inside one retry budget. Startup needs only the advertised listener.
func (s *state) endpoint(ctx context.Context, host bool) (EndpointStatus, error) {
	var hostNetwork bool
	if host {
		facts, err := ceph.FactsOf(s.cluster)
		if err != nil {
			return EndpointStatus{}, err
		}
		hostNetwork = facts.UsesHostNetwork
	}
	observer, err := ceph.Observe(s.cluster)
	if err != nil {
		return EndpointStatus{}, err
	}
	var result EndpointStatus
	err = retry(ctx, s.endpointRetry, func() (bool, error) {
		listener, _, err := s.probeActive(ctx, observer)
		if err == nil && host {
			listener.HostURL, err = s.probeHost(ctx, listener, hostNetwork)
		}
		if err != nil {
			if host && errors.Is(err, ceph.ErrInvalidRequest) {
				return true, err
			}
			return s.stopUnlessReady(ctx, err)
		}
		if err := ctx.Err(); err != nil {
			return true, err
		}
		result = listener
		return true, nil
	})
	return result, err
}

// stopUnlessReady keeps a failed readiness attempt retryable while the
// dashboard is still usable, and stops with both errors once it is not.
func (s *state) stopUnlessReady(ctx context.Context, err error) (bool, error) {
	if readyErr := s.ready(ctx); readyErr != nil {
		return true, errors.Join(err, readyErr)
	}
	return false, err
}

// activeListener reads the registration and advertisement from one map.
// Separate status and services commands could straddle a promotion.
func (s *state) activeListener(ctx context.Context) (EndpointStatus, error) {
	data, err := s.cluster.Ceph(ctx, "mgr", "dump", "--format", "json")
	if err != nil {
		return EndpointStatus{}, err
	}
	var m struct {
		Available  bool   `json:"available"`
		ActiveName string `json:"active_name"`
		ActiveGID  uint64 `json:"active_gid"`
		Services   struct {
			Dashboard string `json:"dashboard"`
		} `json:"services"`
	}
	// MgrMap::dump writes one "module" key per force-disabled module.
	// That unrelated object can repeat keys even on a healthy cluster.
	opts := strictjson.Options{RejectNull: true, AllowDuplicatesInUnknownObjects: true}
	if err := strictjson.Decode(data, &m, opts); err != nil {
		return EndpointStatus{}, fmt.Errorf("decode dashboard MGR map: %w", err)
	}
	if !m.Available || m.ActiveName == "" || m.ActiveGID == 0 {
		return EndpointStatus{}, errors.New("no available active manager registration")
	}
	url := m.Services.Dashboard
	if url == "" {
		return EndpointStatus{}, errors.New("the MGR map advertises no dashboard service")
	}
	parsed, err := neturl.Parse(url)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return EndpointStatus{}, errors.New("the MGR map advertises an invalid dashboard HTTPS URL")
	}
	return EndpointStatus{ActiveName: m.ActiveName, ActiveGID: m.ActiveGID, AdvertisedURL: url}, nil
}

// probeActive keeps login settlement and session data private even when the
// registration changes after the authenticated summary.
func (s *state) probeActive(ctx context.Context, observer *ceph.Observer, paths ...string) (EndpointStatus, probeReport, error) {
	listener, err := s.activeListener(ctx)
	if err != nil {
		return EndpointStatus{}, probeReport{}, err
	}
	// Keep ManagerServices' topology and lifetime checks before login.
	services, err := observer.ManagerServices(ctx)
	if err != nil {
		return EndpointStatus{}, probeReport{}, err
	}
	if services["dashboard"] != listener.AdvertisedURL {
		return EndpointStatus{}, probeReport{}, errors.New("dashboard service disagrees with the MGR map")
	}
	report, err := runProbe(ctx, s.cluster, listener.AdvertisedURL, s.leaf, s.username, s.password, append([]string{summaryPath}, paths...)...)
	s.trackProbe(report, err)
	if err != nil {
		return EndpointStatus{}, probeReport{}, err
	}
	s.registry.addSecret(report.Token)
	if err := checkReadiness(report, listener.ActiveName); err != nil {
		return EndpointStatus{}, report, fmt.Errorf("%s: %w", listener.AdvertisedURL, err)
	}
	if err := s.sameActive(ctx, listener); err != nil {
		return EndpointStatus{}, report, err
	}
	return listener, report, nil
}

// sameActive compares the advertised listener before HostURL is populated.
func (s *state) sameActive(ctx context.Context, listener EndpointStatus) error {
	again, err := s.activeListener(ctx)
	if err != nil {
		return err
	}
	if again != listener {
		return errors.New("the active manager or dashboard advertisement changed during the readiness check")
	}
	return nil
}

// HostEndpoint returns the HTTPS URL at which a process on the Docker host,
// such as the test process or a SUT that runs there, reaches the active
// manager's Dashboard. It runs the readiness check of Endpoint first, then
// connects from the calling process to the returned URL and requires the
// listener to present the installed certificate; that connection sends no
// request. As with Endpoint, the initial state check waits for admission
// under the caller's context before starting the probe timeout.
//
// In bridge mode the URL is the Docker host and the host port that Docker
// mapped to the advertised port of the active manager's container, so the
// cluster must have been started with ceph.WithManagerPorts(8443), the
// module's port; without it HostEndpoint fails with ceph.ErrInvalidRequest.
// Every manager publishes its own host port, so a failover changes the URL:
// call HostEndpoint again after one. A standby's redirect names the active
// manager's container address, which the host may not reach, so the SUT
// follows the new HostEndpoint instead of the redirect. The host name differs
// from the advertised one; the SUT verifies the certificate's name, as with
// Endpoint, for example with the TLS server name. In host mode the URL is the
// one Endpoint returns.
//
//purpose:observation,handoff
func (d *Dashboard) HostEndpoint(ctx context.Context) (string, error) {
	status, err := d.HostEndpointStatus(ctx)
	return status.HostURL, err
}

// HostEndpointStatus runs EndpointStatus and verifies the installed
// certificate at the host URL within the same attempt. The active
// registration and advertisement must still agree after that TLS check.
// In bridge mode this requires ceph.WithManagerPorts(8443) and reports
// ceph.ErrInvalidRequest without publication. In host mode HostURL equals
// AdvertisedURL. On error the entire result is zero.
//
//purpose:observation,handoff
func (d *Dashboard) HostEndpointStatus(ctx context.Context) (EndpointStatus, error) {
	return d.observeEndpoint(ctx, true)
}

// probeHost verifies the host route of the already authenticated listener.
func (s *state) probeHost(ctx context.Context, listener EndpointStatus, hostNetwork bool) (string, error) {
	target := listener.AdvertisedURL
	if !hostNetwork {
		var err error
		if target, err = s.publishedURL(ctx, listener); err != nil {
			return "", err
		}
	}
	if err := presentsCertificate(ctx, target, s.leaf); err != nil {
		return "", fmt.Errorf("%s: %w", target, err)
	}
	if err := s.sameActive(ctx, listener); err != nil {
		return "", err
	}
	return target, nil
}

// publishedURL is listener's URL with the Docker host and the host port of
// the active manager's container.
func (s *state) publishedURL(ctx context.Context, listener EndpointStatus) (string, error) {
	managers, err := s.cluster.Managers(ctx)
	if err != nil {
		return "", err
	}
	for _, manager := range managers {
		if manager.DaemonName != listener.ActiveName {
			continue
		}
		inspect, err := manager.Inspect(ctx)
		if err != nil {
			return "", fmt.Errorf("inspect mgr.%s: %w", manager.DaemonName, faulthook.ClassifyDocker(ctx, err))
		}
		host, err := manager.Host(ctx)
		if err != nil {
			return "", faulthook.ClassifyDocker(ctx, err)
		}
		var ports network.PortMap
		if inspect.NetworkSettings != nil {
			ports = inspect.NetworkSettings.Ports
		}
		return hostURL(listener.AdvertisedURL, host, ports)
	}
	return "", &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: hostEndpointOp,
		Err: fmt.Errorf("the active manager mgr.%s is not a manager of the cluster's fixture, so its published ports are unknown", listener.ActiveName)}
}

const hostEndpointOp = "dashboard host endpoint"

// hostURL replaces the host and port of the advertised URL with host and the
// host port that ports binds to the advertised TCP port.
func hostURL(advertised, host string, ports network.PortMap) (string, error) {
	parsed, err := neturl.Parse(advertised)
	if err != nil || parsed.Port() == "" {
		return "", fmt.Errorf("the advertised dashboard URL %q names no port", advertised)
	}
	port, err := network.ParsePort(parsed.Port() + "/tcp")
	if err != nil {
		return "", fmt.Errorf("the advertised dashboard URL %q: %w", advertised, err)
	}
	for _, binding := range ports[port] {
		if binding.HostPort != "" {
			parsed.Host = net.JoinHostPort(host, binding.HostPort)
			return parsed.String(), nil
		}
	}
	return "", &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: hostEndpointOp,
		Err: fmt.Errorf("the active manager publishes no host port for %s; start the cluster with ceph.WithManagerPorts(%d)", port, port.Num())}
}

// presentsCertificate connects to the HTTPS URL target and requires the
// listener to present the certificate whose SHA-256 fingerprint is want. It
// sends no request. The chain is not verified, for the reason given at
// probeScript.
func presentsCertificate(ctx context.Context, target, want string) error {
	parsed, err := neturl.Parse(target)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	dialer := &tls.Dialer{Config: &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 || fingerprint(state.PeerCertificates[0].Raw) != want {
				return errors.New("the listener presents another certificate than the installed one")
			}
			return nil
		},
	}}
	conn, err := dialer.DialContext(ctx, "tcp", parsed.Host)
	if err != nil {
		return err
	}
	return conn.Close()
}
