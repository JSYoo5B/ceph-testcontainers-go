package dashboard

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	neturl "net/url"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrimage"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/moby/moby/api/types/network"
)

// TLSConfig is the certificate the Dashboard listener presents: a PEM
// certificate chain and its unencrypted RSA private key. The module verifies
// the pair with pyOpenSSL before it serves, and that check rejects other key
// types such as ECDSA, so Start refuses them. The fixture installs it
// for every manager of the cluster, so a manager that becomes active after a
// failover presents the same certificate. The SUT verifies it with its own
// trust anchor and the name in the certificate; the fixture never verifies a
// chain, it only checks that the listener presents this certificate.
type TLSConfig struct {
	CertificatePEM, PrivateKeyPEM []byte
}

// String describes the configuration without the certificate or key.
func (TLSConfig) String() string { return "Dashboard TLS certificate and private key" }

// GoString formats the configuration like String, so %#v does not print the
// key.
func (c TLSConfig) GoString() string { return c.String() }

// Format prints String for every verb and flag.
func (c TLSConfig) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, c.String()) }

// Config selects the listener certificate and the owned account of Start.
//
// Username names the account; empty generates tc-dashboard-<random>. An
// account of that name must not exist: Start never adopts one. Role is the
// one role of the account, a built-in role such as read-only (the default),
// block-manager or administrator, or a role that already exists; Start
// creates no role. The password is generated and satisfies the Dashboard's
// default password policy. Username and Role each contain 1 to 64 ASCII
// characters, starting with a lowercase letter and followed by lowercase
// letters, digits, underscores, periods or hyphens. Start sets the account
// display name to a generated ownership marker. Keep that display name
// unchanged so Restore can verify the account before deletion.
type Config struct {
	TLS      TLSConfig
	Username string
	Role     string
}

// Dashboard is the Ceph Dashboard that Start prepared on one cluster. Copies
// share its state. Its methods are safe for concurrent use. Formatting it
// with any verb prints only its account name, never the password.
type Dashboard struct {
	*state
}

// state is the shared state of a Dashboard.
type state struct {
	mu       lifetimeLock
	cluster  *ceph.Container
	registry *registry
	username string
	password string
	role     string
	// leaf is the fingerprint of the installed certificate.
	leaf string
	cert []byte
	key  []byte

	probesMu       sync.Mutex
	probeCommands  []*ceph.NativeCommandUnstoppedError
	loginUncertain bool

	// Restoration state, in the order Restore undoes it.
	accountMarker string
	accountCreate pendingMutation
	certificate   *configKey
	privateKey    *configKey
	multicluster  *multiclusterState
	module        *override.MGRModuleHandle
	settings      []*override.ConfigHandle
	// suspended holds the module disabled while the fixture replaces what a
	// listener loads. reload is set once a listener can have loaded the
	// fixture's certificate; Restore then restarts a module that stays enabled.
	suspended *override.MGRModuleHandle
	reload    bool
	link      *GatewayLink
	restored  bool
	attempted bool
}

// String names the Dashboard by its account without the password.
func (d Dashboard) String() string {
	if d.state == nil {
		return "Ceph Dashboard"
	}
	return "Ceph Dashboard account " + d.username
}

// GoString formats the Dashboard like String.
func (d Dashboard) GoString() string { return d.String() }

// Format prints String for every verb and flag.
func (d Dashboard) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, d.String()) }

// registry is the per-cluster Dashboard state: the one active Dashboard and
// every secret the fixture created, which diagnostics reports mask.
type registry struct {
	mu      sync.Mutex
	active  *state
	secrets []string
}

const registryKind = "dashboard"

func registryOf(c *ceph.Container) *registry {
	return servicehook.Extension(c, registryKind, func() any { return &registry{} }).(*registry)
}

// Secrets returns the passwords and session tokens the fixture created, also
// of restored Dashboards.
func (r *registry) Secrets() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.secrets)
}

func (r *registry) addSecret(secret string) {
	if secret == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.secrets, secret) {
		r.secrets = append(r.secrets, secret)
	}
}

var namePattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

// Start enables the dashboard module of c, installs cfg.TLS as the
// certificate of every manager, creates the owned account and returns once
// the active manager's listener passed the readiness check of Endpoint.
//
// In a host-network cluster every manager present at Start gets its own free
// host port on the cluster's public address, because the managers share the
// host's ports; a manager added later uses the module's default port 8443.
// The ports are reserved and released just before the module binds them, so
// a port another process takes in between fails the readiness check. In
// bridge mode the listener is the manager's container address on the cluster
// network with port 8443, which containers on that network reach; a process
// on the Docker host reaches it through the host port that
// ceph.WithManagerPorts(8443) publishes, at the URL of HostEndpoint.
//
// The module reads its certificate only when a manager loads it. On a cluster
// that already stores a certificate and key, Start replaces them while the
// module is disabled; when the module was enabled, Start disables and enables
// it, which restarts every manager. A cluster without a stored pair gets no
// such restart. Start refuses, with ceph.ErrInvalidRequest and before any
// change, a certificate or key stored for one registered manager alone
// (ceph dashboard set-ssl-certificate <manager>), which that manager would
// prefer to the installed one.
//
// The module's enabled state and the listener options are held through
// override handles, so a second Start on the same cluster, or an
// override.SetMGRModule of the dashboard module, is refused while a Dashboard
// is active. A Start while another handle holds the dashboard module fails
// before it changes a stored certificate, a key or a listener option; restore
// that handle first. Start refuses a manager image without the dashboard module or
// with a dashboard module that cannot run, with ceph.ErrImageCapability and
// the module's native error, before any change.
//
// A Start that fails after its first change returns the Dashboard together
// with the error: its Restore undoes what Start changed. Errors never contain
// the password, the private key or a session token.
//
//purpose:construction,handoff
func Start(ctx context.Context, c *ceph.Container, cfg Config) (*Dashboard, error) {
	const op = "dashboard.Start"
	if c == nil {
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the cluster is nil")}
	}
	cfg, leaf, err := normalizeConfig(cfg)
	if err != nil {
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: err}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reg := registryOf(c)
	s := &state{cluster: c, registry: reg, username: cfg.Username, role: cfg.Role, leaf: leaf,
		cert: slices.Clone(cfg.TLS.CertificatePEM), key: slices.Clone(cfg.TLS.PrivateKeyPEM)}
	if err := clusterutil.LockMutex(ctx, &reg.mu); err != nil {
		return nil, err
	}
	if reg.active != nil {
		reg.mu.Unlock()
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the cluster already has an active fixture Dashboard")}
	}
	reg.active = s
	reg.mu.Unlock()
	if s.password, err = generatePassword(); err != nil {
		s.release()
		return nil, err
	}
	reg.addSecret(s.password)
	d := &Dashboard{s}
	if err := s.start(ctx); err != nil {
		if !s.attempted {
			s.release()
			return nil, err
		}
		return d, fmt.Errorf("%s: %w", op, err)
	}
	return d, nil
}

func normalizeConfig(cfg Config) (Config, string, error) {
	pair, err := tls.X509KeyPair(cfg.TLS.CertificatePEM, cfg.TLS.PrivateKeyPEM)
	if err != nil || len(pair.Certificate) == 0 {
		return cfg, "", errors.New("dashboard TLS requires a valid PEM certificate chain and matching unencrypted private key")
	}
	if _, ok := pair.PrivateKey.(*rsa.PrivateKey); !ok {
		return cfg, "", errors.New("dashboard TLS requires an RSA private key; the module's certificate check rejects other key types")
	}
	if cfg.Username == "" {
		suffix := make([]byte, 4)
		if _, err := rand.Read(suffix); err != nil {
			return cfg, "", err
		}
		cfg.Username = "tc-dashboard-" + hex.EncodeToString(suffix)
	}
	if cfg.Role == "" {
		cfg.Role = "read-only"
	}
	if !namePattern.MatchString(cfg.Username) || !namePattern.MatchString(cfg.Role) {
		return cfg, "", errors.New("dashboard username and role must be lower-case names of letters, digits, '_', '.' and '-'")
	}
	return cfg, fingerprint(pair.Certificate[0]), nil
}

// release forgets s as the cluster's active Dashboard.
func (s *state) release() {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	if s.registry.active == s {
		s.registry.active = nil
	}
}

func (s *state) start(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(s.cluster))
	defer cancel()
	observer, err := ceph.Observe(s.cluster)
	if err != nil {
		return err
	}
	if err := checkModule(ctx, observer); err != nil {
		return err
	}
	facts, err := ceph.FactsOf(s.cluster)
	if err != nil {
		return err
	}
	prior, err := readPriorListener(ctx, s.cluster, observer)
	if err != nil {
		return err
	}
	s.attempted = true
	if err := s.claim(ctx, prior); err != nil {
		return err
	}
	if facts.UsesHostNetwork {
		if err := s.hostListeners(ctx, observer, facts.PublicAddress); err != nil {
			return err
		}
	}
	if s.multicluster, err = readMulticluster(ctx, s.cluster); err != nil {
		return err
	}
	if err := s.serve(ctx, prior, runWithInput); err != nil {
		return err
	}
	if err := s.createAccount(ctx, runWithInput); err != nil {
		return err
	}
	_, err = s.endpoint(ctx, false)
	return err
}

// checkModule refuses a manager image without a runnable dashboard module.
func checkModule(ctx context.Context, observer *ceph.Observer) error {
	return mgrimage.CheckDashboard(ctx, observer)
}

// hostListeners gives every current manager its own reserved host port on
// address and makes the module advertise address.
func (s *state) hostListeners(ctx context.Context, observer *ceph.Observer, address string) (err error) {
	status, err := observer.ManagerStatus(ctx)
	if err != nil {
		return err
	}
	names := []string{}
	if status.ActiveName != "" {
		names = append(names, status.ActiveName)
	}
	for _, standby := range status.Standbys {
		names = append(names, standby.Name)
	}
	ports, release, err := servicehook.ReserveHostPorts(ctx, s.cluster, len(names))
	if err != nil {
		return fmt.Errorf("reserve dashboard host ports: %w", err)
	}
	// The reservation holds the ports until it is released, and the module
	// must bind them, so it is released before the module is enabled. Another
	// process can take a port in between; the listener then fails to bind and
	// the readiness check of Start fails.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if releaseErr := release(cleanup); releaseErr != nil {
			err = errors.Join(err, fmt.Errorf("release dashboard host ports: %w", releaseErr))
		}
	}()
	for _, setting := range hostListenerSettings(address, names, ports) {
		handle, setErr := override.SetConfig(ctx, s.cluster, setting)
		s.settings = append(s.settings, handle)
		if setErr != nil {
			return setErr
		}
	}
	return nil
}

// hostListenerSettings are the module settings of hostListeners: the
// advertised address, and the port of each manager in names, localized to
// that manager's name.
func hostListenerSettings(address string, names []string, ports []int) []ceph.ConfigSetting {
	settings := []ceph.ConfigSetting{{Section: "mgr", Name: "mgr/dashboard/server_addr", Value: address}}
	for i, name := range names {
		settings = append(settings, ceph.ConfigSetting{Section: "mgr", Name: "mgr/dashboard/" + name + "/ssl_server_port", Value: strconv.Itoa(ports[i])})
	}
	return settings
}

// waitCommands waits until the loaded module accepts its commands; a module
// that is enabled but still loading refuses them with ENOTSUP.
func waitCommands(ctx context.Context, c *ceph.Container) error {
	return retry(ctx, time.Second, func() (bool, error) {
		_, err := c.Ceph(ctx, "dashboard", "get-jwt-token-ttl")
		return false, err
	})
}

// inputCommand runs a native Ceph command with a secret on standard input.
//
//testdouble:dependency-port
type inputCommand func(context.Context, *ceph.Container, string, []byte, ...string) error

// certificateCommands are the commands that store the certificate and the key
// from their standard input.
type certificateCommands struct {
	certificate, privateKey []string
}

var (
	// moduleCommands need the loaded module.
	moduleCommands = certificateCommands{
		certificate: []string{"dashboard", "set-ssl-certificate", "-i", "-"},
		privateKey:  []string{"dashboard", "set-ssl-certificate-key", "-i", "-"},
	}
	// storeCommands write the same entries while the module is disabled.
	storeCommands = certificateCommands{
		certificate: []string{"config-key", "set", certificateKey, "-i", "-"},
		privateKey:  []string{"config-key", "set", privateKeyKey, "-i", "-"},
	}
)

// installCertificate records the stored certificate and key and installs the
// configured ones for every manager.
func (s *state) installCertificate(ctx context.Context, write inputCommand, commands certificateCommands) error {
	var err error
	if s.certificate, err = readConfigKey(ctx, s.cluster, certificateKey); err != nil {
		return err
	}
	if s.privateKey, err = readConfigKey(ctx, s.cluster, privateKeyKey); err != nil {
		return err
	}
	s.certificate.installed = s.cert
	if err := write(ctx, s.cluster, "install dashboard certificate", s.cert, commands.certificate...); err != nil {
		return s.certificate.write.track(err)
	}
	s.privateKey.installed = s.key
	return s.privateKey.write.track(write(ctx, s.cluster, "install dashboard private key", s.key, commands.privateKey...))
}

// createAccount creates the owned account; an existing one is refused.
func (s *state) createAccount(ctx context.Context, write inputCommand) error {
	if _, err := s.cluster.Ceph(ctx, "dashboard", "ac-user-show", s.username); err == nil {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "create dashboard account", Err: fmt.Errorf("dashboard account %s already exists", s.username)}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// Both creation and its readback can lose their reply. The display name
	// binds cleanup to this creation attempt even then.
	s.accountMarker = "tc-dashboard-" + rand.Text()
	if err := write(ctx, s.cluster, "create dashboard account", []byte(s.password), "dashboard", "ac-user-create", s.username, "-i", "-", s.role, s.accountMarker); err != nil {
		return s.accountCreate.track(err)
	}
	return s.checkAccount(ctx)
}

// A pendingMutation holds the specific command that could still change a
// resource after its caller returned. Restore settles it before reading the
// resource or issuing another write.
type pendingMutation struct {
	command *ceph.NativeCommandUnstoppedError
}

func (p *pendingMutation) track(err error) error {
	errors.As(err, &p.command)
	return err
}

func (p *pendingMutation) settle(ctx context.Context) error {
	if p.command == nil {
		return nil
	}
	if err := p.command.Stop(ctx); err != nil {
		return err
	}
	p.command = nil
	return nil
}

// runWithInput runs a ceph CLI command in the control container with input as
// its standard input, so that secrets stay out of its arguments. The command
// runs once: unlike ceph.Container.Ceph, a native command is not run again
// when no MON answered within --connect-timeout, so it gets twice the 5
// seconds that the ceph package's own commands allow for each connection.
func runWithInput(ctx context.Context, c *ceph.Container, label string, input []byte, args ...string) error {
	result, _, err := runInputCommand(ctx, c, ceph.NativeCommand{
		Argv: append([]string{"ceph", "--connect-timeout", "10"}, args...), Timeout: time.Minute,
		MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: label,
	}, input)
	if err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return servicehook.NativeFailure("ceph", result.ExitCode, nil, result.Stderr)
	}
	return nil
}

// Credentials returns the owned account's login name and password for the SUT.
// Keep its display name unchanged. Restore uses it as the ownership marker.
//
//purpose:handoff
func (d *Dashboard) Credentials() (username, password string) {
	if d == nil || d.state == nil {
		return "", ""
	}
	return d.username, d.password
}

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
	err = retry(ctx, 2*time.Second, func() (bool, error) {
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

// Restore removes the gateway link of AddGateway, if any, deletes the owned
// account, puts the certificate and key that were stored before Start back
// (or removes them), and restores the module's enabled state and listener
// options. It removes the module's multi-cluster record only if it was absent
// at Start and now identifies the owned account in the current user and every
// cluster row.
//
// Restore waits for admitted observations and refuses new observations after
// successful restoration. It also stops an unconfirmed native probe before
// cleanup. A login without a definitive server response prevents restoration:
// stopping the HTTP client cannot prove that the server finished writing its
// multi-cluster record. Such uncertainty retains ownership and requires
// terminating the disposable cluster; Restore cannot clear server uncertainty.
// Retrying Restore retries command stopping, not the missing server response.
//
// For an interrupted account, TLS or gateway API key write, Restore confirms
// the command has stopped before using the resource's state to complete that step. It
// verifies the account's display name against the ownership marker set at
// creation. Keep the display name unchanged. If it differs, Restore
// preserves the account and returns ceph.ErrInvalidRequest.
// An outside change to a certificate, key, listener option or
// module state that would be overwritten is refused. External account
// changes must not race the native read and delete commands.
// Once observations are settled, Restore still attempts the listener options.
// It keeps the module enabled
// until the preceding steps succeed, retains the fixture slot on error, and
// retries unfinished steps on the next call. When it disables the module it
// waits for the MGR map to withdraw the service. A module that was enabled
// before Start is disabled and enabled once more after the other steps, which
// restarts every manager: its listeners then serve the certificate stored
// before Start, or wait for one if none was stored. Restore does not wait for
// those listeners to answer. A deleted account is not an
// error. The module's own records, such as its access database and
// session-token signing key, stay. Restore is idempotent.
//
//purpose:construction,handoff,lifetime
func (d *Dashboard) Restore(ctx context.Context) error {
	if d == nil || d.state == nil {
		return servicehook.Invalid(errors.New("dashboard is unavailable"))
	}
	return d.restore(ctx)
}

func (s *state) restore(ctx context.Context) error {
	if err := s.mu.write(ctx); err != nil {
		return err
	}
	defer s.mu.Unlock()
	if s.restored {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(s.cluster))
	defer cancel()
	if err := s.settleProbes(ctx); err != nil {
		return err
	}
	var errs []error
	if s.link != nil {
		if err := s.link.remove(ctx); err != nil {
			errs = append(errs, err)
		} else {
			s.link = nil
		}
	}
	// The dashboard commands need the module, so they run before the module
	// is restored.
	if s.accountMarker != "" {
		if err := s.deleteAccount(ctx); err != nil {
			errs = append(errs, err)
		} else {
			s.accountMarker = ""
		}
	}
	if s.multicluster != nil {
		if err := s.multicluster.restore(ctx, s.cluster, s.username); err != nil {
			errs = append(errs, err)
		} else {
			s.multicluster = nil
		}
	}
	for _, key := range []**configKey{&s.certificate, &s.privateKey} {
		if *key == nil {
			continue
		}
		if err := (*key).restore(ctx, s.cluster); err != nil {
			errs = append(errs, err)
		} else {
			*key = nil
		}
	}
	if len(errs) == 0 && s.module != nil {
		if err := restoreModule(ctx, s.module); err != nil {
			errs = append(errs, err)
		} else if err := waitServiceWithdrawn(ctx, s.cluster); err != nil {
			errs = append(errs, err)
		} else {
			s.module = nil
		}
	}
	for i := len(s.settings) - 1; i >= 0; i-- {
		if err := s.settings[i].Restore(ctx); err != nil {
			errs = append(errs, err)
		} else {
			s.settings = slices.Delete(s.settings, i, i+1)
		}
	}
	// The listeners read the restored values, so they restart last.
	if len(errs) == 0 {
		if err := s.reloadPrior(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("restore dashboard: %w", errors.Join(errs...))
	}
	s.restored = true
	s.release()
	return nil
}

// restoreModule restores the module's enabled state. Disabling or enabling a
// module makes every manager respawn, and the handle's readback fails while
// no manager is available, so a failure other than a refusal is retried
// until ctx ends; the handle reconciles an earlier uncertain restoration.
func restoreModule(ctx context.Context, module *override.MGRModuleHandle) error {
	return retry(ctx, 2*time.Second, func() (bool, error) {
		err := module.Restore(ctx)
		return errors.Is(err, ceph.ErrInvalidRequest), err
	})
}

// waitServiceWithdrawn waits, when the restored module is disabled, until
// the MGR map no longer advertises the dashboard service. The map keeps the
// service of a disabled module until the respawned active manager reports
// again, which takes seconds on Squid.
func waitServiceWithdrawn(ctx context.Context, c *ceph.Container) error {
	observer, err := ceph.Observe(c)
	if err != nil {
		return err
	}
	return retry(ctx, 2*time.Second, func() (bool, error) {
		modules, err := observer.MGRModules(ctx)
		if err != nil {
			return false, err
		}
		enabled := false
		for _, module := range modules {
			if module.Name == "dashboard" {
				enabled = module.Enabled
			}
		}
		if enabled {
			return false, nil
		}
		services, err := observer.ManagerServices(ctx)
		if err != nil {
			return false, err
		}
		if _, found := services["dashboard"]; found {
			return false, errors.New("the MGR map still advertises the dashboard service")
		}
		return false, nil
	})
}

// checkAccount verifies the creation marker in the native account. The
// full account record contains a password hash and must stay out of errors.
func (s *state) checkAccount(ctx context.Context) error {
	data, err := s.cluster.Ceph(ctx, "dashboard", "ac-user-show", s.username)
	if err != nil {
		return err
	}
	var account struct {
		Username string `json:"username"`
		Name     string `json:"name"`
	}
	if err := strictjson.Decode(data, &account, strictjson.Options{RejectNull: true}); err != nil {
		return errors.New("decode dashboard account")
	}
	if account.Username != s.username || s.accountMarker == "" || account.Name != s.accountMarker {
		return servicehook.Invalid(fmt.Errorf("dashboard account %s does not carry its creation marker", s.username))
	}
	return nil
}

func (s *state) deleteAccount(ctx context.Context) error {
	if err := s.accountCreate.settle(ctx); err != nil {
		return err
	}
	if err := s.checkAccount(ctx); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if _, err := s.cluster.Ceph(ctx, "dashboard", "ac-user-delete", s.username); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("delete dashboard account %s: %w", s.username, err)
	}
	return nil
}

// configKey is one config-key entry that Start replaced.
type configKey struct {
	replacedValue
}

// configKeyValue reads a config-key entry and whether it exists.
func configKeyValue(ctx context.Context, c *ceph.Container, name string) ([]byte, bool, error) {
	value, err := c.Ceph(ctx, "config-key", "get", name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", name, err)
	}
	return value, true, nil
}

func readConfigKey(ctx context.Context, c *ceph.Container, name string) (*configKey, error) {
	value, found, err := configKeyValue(ctx, c, name)
	if err != nil {
		return nil, err
	}
	return &configKey{replacedValue{name: name, existed: found, previous: value}}, nil
}

// restore puts the prior entry back, or removes an entry that did not exist
// before Start, when the stored entry is still the one Start installed.
func (k *configKey) restore(ctx context.Context, c *ceph.Container) error {
	return k.replacedValue.restore(ctx,
		func(ctx context.Context) ([]byte, bool, error) { return configKeyValue(ctx, c, k.name) },
		func(ctx context.Context) error {
			_, err := c.Ceph(ctx, "config-key", "rm", k.name)
			return err
		},
		func(ctx context.Context, previous []byte) error {
			return runWithInput(ctx, c, "restore "+k.name, previous, "config-key", "set", k.name, "-i", "-")
		})
}

// multiclusterState is the module's multi-cluster record before Start. The
// module can write it with the session token at login. Restore removes a new
// record with positive evidence that it belongs to the owned account.
type multiclusterState struct {
	existed bool
}

const multiclusterOption = "mgr/dashboard/MULTICLUSTER_CONFIG"

func readMulticluster(ctx context.Context, c *ceph.Container) (*multiclusterState, error) {
	_, found, err := multiclusterValue(ctx, c)
	if err != nil {
		return nil, err
	}
	return &multiclusterState{existed: found}, nil
}

func multiclusterValue(ctx context.Context, c *ceph.Container) (string, bool, error) {
	return managerOption(ctx, c, multiclusterOption)
}

// managerOption reads the unmasked mgr entry that the module commands write.
// Decode locally to distinguish an absent option from an explicitly empty
// value and to reject ambiguous unmasked entries before restoring a setting.
func managerOption(ctx context.Context, c *ceph.Container, name string) (string, bool, error) {
	data, err := c.Ceph(ctx, "config", "dump", "--format", "json")
	if err != nil {
		return "", false, err
	}
	var entries []struct {
		Section string  `json:"section"`
		Mask    string  `json:"mask"`
		Name    string  `json:"name"`
		Value   *string `json:"value"`
	}
	if err := strictjson.Decode(data, &entries, strictjson.Options{RejectNull: true}); err != nil || entries == nil {
		return "", false, errors.New("decode config dump")
	}
	var value *string
	for _, entry := range entries {
		if entry.Section == "mgr" && entry.Mask == "" && entry.Name == name {
			if value != nil || entry.Value == nil {
				return "", false, errors.New("invalid stored manager configuration entry")
			}
			value = entry.Value
		}
	}
	if value == nil {
		return "", false, nil
	}
	return *value, true, nil
}

func (m *multiclusterState) restore(ctx context.Context, c *ceph.Container, username string) error {
	if m.existed {
		return nil
	}
	value, found, err := multiclusterValue(ctx, c)
	if err != nil || !found {
		return err
	}
	if !onlyUser(value, username) {
		return nil
	}
	if _, err := c.Ceph(ctx, "config", "rm", "mgr", multiclusterOption); err != nil {
		return fmt.Errorf("remove the dashboard multi-cluster record: %w", err)
	}
	return nil
}

// onlyUser requires the owned account in the current user and in every row
// of a nonempty cluster configuration.
func onlyUser(value, username string) bool {
	var record struct {
		CurrentUser string `json:"current_user"`
		Config      map[string][]struct {
			User string `json:"user"`
		} `json:"config"`
	}
	if strictjson.Decode([]byte(value), &record, strictjson.Options{RejectNull: true}) != nil ||
		username == "" || record.CurrentUser != username || len(record.Config) == 0 {
		return false
	}
	for _, clusters := range record.Config {
		if len(clusters) == 0 {
			return false
		}
		for _, cluster := range clusters {
			if cluster.User != username {
				return false
			}
		}
	}
	return true
}

// passwordAlphabets avoid vowels and the letters of the words that the
// default password policy excludes, such as osd, rbd and nfs.
var passwordAlphabets = []string{"BCDGHJKMPQTVWXZ", "bcdghjkmpqtvwxz", "23456789", "-_"}

// generatePassword returns a 24-character password that cycles through the
// character classes, so it has every class and no repeated or sequential
// neighbours, which the default policy accepts.
func generatePassword() (string, error) {
	random := make([]byte, 24)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	password := make([]byte, 0, len(random))
	for i, b := range random {
		alphabet := passwordAlphabets[i%len(passwordAlphabets)]
		password = append(password, alphabet[int(b)%len(alphabet)])
	}
	return string(password), nil
}

// lifetimeLock queues admission, not the observations themselves. A writer
// waiting for readers to drain must not be starved by new observations.
type lifetimeLock struct {
	sync.RWMutex
	queue sync.Mutex
}

func (mu *lifetimeLock) read(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &mu.queue); err != nil {
		return err
	}
	defer mu.queue.Unlock()
	return clusterutil.RLockMutex(ctx, &mu.RWMutex)
}

func (mu *lifetimeLock) write(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &mu.queue); err != nil {
		return err
	}
	defer mu.queue.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mu.TryLock() {
			if err := ctx.Err(); err != nil {
				mu.Unlock()
				return err
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}
