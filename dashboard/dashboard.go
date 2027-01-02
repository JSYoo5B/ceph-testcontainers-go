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
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrimage"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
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

// endpointRetryInterval is the endpointRetry of a started Dashboard.
const endpointRetryInterval = 2 * time.Second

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

	// endpointRetry is the pause between two readiness attempts of endpoint.
	endpointRetry  time.Duration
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
	s := &state{cluster: c, registry: reg, username: cfg.Username, role: cfg.Role, leaf: leaf, endpointRetry: endpointRetryInterval,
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
	if err := mgrimage.CheckDashboard(ctx, observer); err != nil {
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
