package rgw

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// TLSConfig enables a native Beast HTTPS listener alongside HTTP. Supply
// a PEM certificate chain and matching unencrypted private key. No proxy is
// involved. Clients must explicitly trust its CA and use a matching hostname.
// Files live only in the owned RGW container; descriptors never log key bytes.
//
// The bytes are copied; the certificate and key are written to /tc/rgw-tls.pem
// with mode 0600 inside the gateway container only. In bridge mode container
// ports 7480 (HTTP) and 7481 (HTTPS) are mapped to random host ports; in host
// mode two free host ports are reserved. Startup verifies that the gateway
// process owns the HTTPS socket and that the listener presents the configured
// certificate. ceph.NetworkConfig.WithMessengerMode does not enable HTTPS.
// Gateway.ReplaceTLS replaces the material of a running gateway.
type TLSConfig struct {
	CertificatePEM, PrivateKeyPEM []byte
}

// String describes the configuration without the certificate or key.
func (TLSConfig) String() string { return "RGW TLS certificate and private key" }

// GoString formats the configuration like String, so %#v does not print the
// key.
func (c TLSConfig) GoString() string { return c.String() }

// Format prints String for every verb and flag, so no verb, such as %d or %t,
// walks the fields.
func (c TLSConfig) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, c.String()) }

// String names the gateway without its S3 credentials or TLS key.
func (g Gateway) String() string { return "RGW gateway " + g.config.Name }

// GoString formats the gateway like String, so %#v does not print its
// credentials.
func (g Gateway) GoString() string { return g.String() }

// Format prints String for every verb and flag, so no verb, such as %d or %t,
// walks the fields.
func (g Gateway) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, g.String()) }

func normalizeRGWTLSConfig(config *TLSConfig) (*TLSConfig, error) {
	if config == nil {
		return nil, nil
	}
	if _, err := tls.X509KeyPair(config.CertificatePEM, config.PrivateKeyPEM); err != nil {
		return nil, servicehook.Invalid(errors.New("RGW TLS requires a valid PEM certificate chain and matching unencrypted private key"))
	}
	return &TLSConfig{CertificatePEM: slices.Clone(config.CertificatePEM), PrivateKeyPEM: slices.Clone(config.PrivateKeyPEM)}, nil
}

// rgwTLSFile is the combined certificate chain and private key that the
// native Beast frontend loads when the gateway starts.
const rgwTLSFile = "/tc/rgw-tls.pem"

// rgwTLSFileContent is the content of rgwTLSFile for config.
func rgwTLSFileContent(config *TLSConfig) []byte {
	pem := append(slices.Clone(config.CertificatePEM), '\n')
	return append(pem, config.PrivateKeyPEM...)
}

func rgwTLSOptions(port int, config *TLSConfig) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEnv(map[string]string{"CEPH_RGW_TLS_PORT": strconv.Itoa(port)}),
		testcontainers.WithFiles(testcontainers.ContainerFile{Reader: bytes.NewReader(rgwTLSFileContent(config)), ContainerFilePath: rgwTLSFile, FileMode: 0o600}),
	}
}

// tlsListener is the certificate material that one gateway's native HTTPS
// listener is expected to serve. Copies of the Gateway share it, and the
// readiness check of every start of the gateway container, including the
// restarts of placement, multisite and the caller, reads it then.
type tlsListener struct {
	mu       sync.Mutex
	config   *TLSConfig
	pending  *tlsInstallation
	override *tlsOverride // guarded by the cluster lock
}

type tlsInstallation struct {
	container      testcontainers.Container
	previous, next *TLSConfig
	receipt        string
}

// reconcile confirms that an uncertain installer completed before reading the live PEM.
// Both replacement retries and ordinary startup readiness pass this boundary.
func (l *tlsListener) reconcile(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.pending
	if p == nil {
		return nil
	}
	completed, err := servicehook.Command(ctx, p.container, "cat", p.receipt)
	if err != nil {
		return fmt.Errorf("RGW TLS installation completion is unknown; retry when its completion record is available: %w", err)
	}
	exit, err := strconv.Atoi(strings.TrimSpace(string(completed)))
	if err != nil || exit < 0 || exit > 255 {
		return errors.New("RGW TLS installation completion record is incomplete")
	}
	data, err := servicehook.Command(ctx, p.container, "cat", rgwTLSFile)
	if err != nil {
		return fmt.Errorf("read installed RGW TLS material: %w", err)
	}
	switch {
	case bytes.Equal(data, rgwTLSFileContent(p.next)):
		l.config = p.next
	case bytes.Equal(data, rgwTLSFileContent(p.previous)):
		l.config = p.previous
	default:
		return errors.New("installed RGW TLS material differs from both recorded candidates")
	}
	l.pending = nil
	return nil
}

// newTLSListener returns the listener state of normalized config; nil for a
// gateway without TLS.
func newTLSListener(config *TLSConfig) *tlsListener {
	if config == nil {
		return nil
	}
	return &tlsListener{config: config}
}

func (l *tlsListener) material() *TLSConfig {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.config
}

func (l *tlsListener) set(config *TLSConfig) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.config = config
}

// fingerprint is the hex SHA-256 of the expected leaf certificate.
func (l *tlsListener) fingerprint() string {
	config := l.material()
	pair, _ := tls.X509KeyPair(config.CertificatePEM, config.PrivateKeyPEM)
	digest := sha256.Sum256(pair.Certificate[0])
	return hex.EncodeToString(digest[:])
}

const rgwTLSInstall = `mv -f "$1" "$2"
result=$?
printf '%s\n' "$result" > "$3" || exit 1
exit "$result"
`

// ReplaceTLS replaces the certificate chain and private key that this
// gateway's native HTTPS listener serves, for a test of how the SUT meets a
// renewed certificate or a changed CA. The change is one-way: ReplaceTLS
// retains no prior material, so use OverrideTLS when the test needs the
// previous material back. Beast loads the material only when the gateway
// starts, so ReplaceTLS installs it in the gateway container and restarts
// it: the gateway refuses connections while it restarts, connections
// established before are closed rather than moved to the new certificate,
// and requests in flight can fail with an unknown outcome. Only connections
// made afterwards see the new certificate. The restart completes when the
// listener presents the new leaf certificate, and every later start of the
// container expects it too.
//
// In bridge mode the restarted gateway can get new mapped host ports: call
// S3SecureEndpoint and S3Endpoint again afterwards. In host mode it keeps its
// selected ports. The gateway must be running, and config must hold a valid
// PEM chain and its unencrypted private key; the bytes are copied. Trust is
// the SUT's own: ReplaceTLS changes no client configuration, so a test
// supplies the new CA to the SUT the way it reads its configuration.
// An uncertain installation is settled and read back before replacement
// retries or startup readiness. A command interrupted before recording
// completion remains unknown, even if it changed the file. If its completion
// cannot be established, terminate the disposable container. If recovery fails, the error retains
// the uncertainty and later calls retry it. Once installed, new material
// remains installed even if Stop or Start fails. A Stop error does not prove
// whether the gateway stopped. While its original generation still runs,
// replacement retries refuse another restart. Confirm it has stopped before
// starting it, or retry the same replacement after it stops. Connections to
// the original running process may still see its previous certificate.
//
//purpose:condition
func (g *Gateway) ReplaceTLS(ctx context.Context, config TLSConfig) error {
	next, err := normalizeRGWTLSConfig(&config)
	if err != nil {
		return err
	}
	return g.withTLS(ctx, func(ctx context.Context, c *ceph.Container, owned *Gateway) error {
		return replaceTLS(ctx, c, owned.Container, owned.tls, next)
	})
}

func (g *Gateway) withTLS(ctx context.Context, fn func(context.Context, *ceph.Container, *Gateway) error) error {
	if g == nil {
		return errNilCluster
	}
	cluster := g.base().Cluster()
	if cluster == nil {
		return errNilCluster
	}
	if err := gwbase.LockCluster(ctx, cluster); err != nil {
		return err
	}
	defer servicehook.Unlock(cluster)
	if servicehook.Closed(cluster) {
		return servicehook.Invalid(errors.New("ceph cluster is terminated"))
	}
	owned, ok := gateways(cluster).byName[g.GatewayName]
	if !ok || owned == nil || owned.tls == nil || owned.tls != g.tls || owned.Container == nil {
		if g.tls == nil {
			return servicehook.Invalid(errors.New("RGW native TLS listener is not configured"))
		}
		return servicehook.Invalid(fmt.Errorf("RGW gateway %q is not owned by this cluster, or this descriptor is stale", g.GatewayName))
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(cluster))
	defer cancel()
	return fn(ctx, cluster, owned)
}

// TLSOverrideHandle retains the prior listener material until Restore.
// Copies share the same restoration state.
type TLSOverrideHandle struct{ state *tlsOverride }
type tlsOverride struct {
	gateway     Gateway
	prior, next *TLSConfig
	// restored and displaced are read before the cluster lock, so a settled
	// override needs neither the gateway nor the cluster. displaced is the
	// refusal of a confirmed outside edit.
	restored  atomic.Bool
	displaced atomic.Pointer[error]
}

// OverrideTLS replaces the listener as ReplaceTLS does and retains its
// previous certificate and key for Restore. A refused call returns a nil
// handle; keep a handle returned with an error. Serialize external
// replacements and restart operations. Only the fixture's expected material
// is tracked, not external file edits.
//
//purpose:condition
func (g *Gateway) OverrideTLS(ctx context.Context, config TLSConfig) (*TLSOverrideHandle, error) {
	next, err := normalizeRGWTLSConfig(&config)
	if err != nil {
		return nil, err
	}
	var h *TLSOverrideHandle
	err = g.withTLS(ctx, func(ctx context.Context, c *ceph.Container, owned *Gateway) error {
		l := owned.tls
		if l.override != nil {
			return servicehook.Invalid(errors.New("restore the existing TLS override first"))
		}
		if err := l.reconcile(ctx); err != nil {
			return err
		}
		prior := l.material()
		err := replaceTLS(ctx, c, owned.Container, l, next)
		// A pending install may still replace the file. Once settled, the
		// listener retains the original config pointer if nothing changed.
		l.mu.Lock()
		defer l.mu.Unlock()
		if err != nil && l.pending == nil && l.config == prior {
			return err
		}
		l.override = &tlsOverride{gateway: *owned, prior: prior, next: next}
		h = &TLSOverrideHandle{state: l.override}
		return err
	})
	return h, err
}

// Restore reinstalls the prior material and restarts the gateway. Refresh
// mapped endpoints as after ReplaceTLS. Retry an uncertain restart before
// using the gateway again. Restore on a nil handle is a no-op, and after a
// successful Restore later calls on any copy return nil, even once the
// gateway is removed or the cluster is closed. Expected material that is
// neither the prior nor the applied one is an outside edit: Restore refuses
// it with ceph.ErrInvalidRequest and releases the override, so a new
// OverrideTLS is accepted, and every copy returns the same refusal.
//
//purpose:condition,lifetime
func (h *TLSOverrideHandle) Restore(ctx context.Context) error {
	if h == nil || h.state == nil {
		return nil
	}
	s := h.state
	if done, err := s.finished(); done {
		return err
	}
	return s.gateway.withTLS(ctx, func(ctx context.Context, c *ceph.Container, owned *Gateway) error {
		if done, err := s.finished(); done {
			return err
		}
		l := owned.tls
		if err := l.reconcile(ctx); err != nil {
			return err
		}
		if l.override != s {
			return servicehook.Invalid(errors.New("TLS override is not tracked by this gateway"))
		}
		current := rgwTLSFileContent(l.material())
		if !bytes.Equal(current, rgwTLSFileContent(s.prior)) && !bytes.Equal(current, rgwTLSFileContent(s.next)) {
			refusal := servicehook.Invalid(errors.New("TLS material changed outside this override"))
			s.displaced.Store(&refusal)
			s.prior, s.next, l.override = nil, nil, nil
			return refusal
		}
		if err := replaceTLS(ctx, c, owned.Container, l, s.prior); err != nil {
			return err
		}
		s.restored.Store(true)
		s.prior, s.next, l.override = nil, nil, nil
		return nil
	})
}

// finished reports whether a Restore already settled the override, and its
// result.
func (s *tlsOverride) finished() (bool, error) {
	if refusal := s.displaced.Load(); refusal != nil {
		return true, *refusal
	}
	return s.restored.Load(), nil
}

// replaceTLS installs next in the running gateway container ctr, whose
// expected material listener holds, and restarts it through the restart
// protocol that every RGW restart of the container shares. A restart that an
// earlier call left unfinished is settled first: when settling it started
// the gateway with next already installed, the replacement is complete.
func replaceTLS(ctx context.Context, cluster *ceph.Container, ctr testcontainers.Container, listener *tlsListener, next *TLSConfig) error {
	target := gwbase.RestartTarget{Cluster: cluster, Container: ctr}
	resumed, err := target.Resume(ctx)
	if err != nil {
		return fmt.Errorf("settle the pending RGW restart before replacing its TLS certificate: %w", err)
	}
	if resumed.Started && resumed.Owner == listener && bytes.Equal(rgwTLSFileContent(next), rgwTLSFileContent(listener.material())) {
		return nil
	}
	state, err := ctr.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect RGW before replacing its TLS certificate: %w", faulthook.ClassifyDocker(ctx, err))
	}
	if state == nil || !state.Running || state.Paused || state.Restarting {
		return servicehook.Invalid(errors.New("RGW gateway is not running; its TLS certificate is replaced only in a running gateway"))
	}
	if err := listener.reconcile(ctx); err != nil {
		return err
	}
	if err := installTLSFile(ctx, ctr, listener, next); err != nil {
		return err
	}
	if err := target.Restart(ctx, gwbase.Restart{Owner: listener}); err != nil {
		return fmt.Errorf("restart RGW with the replaced TLS certificate, which stays installed: %w", err)
	}
	return nil
}

// installTLSFile gives each upload its own staging path. A late upload can
// only change its own candidate. The completion record proves that its mv
// finished before readback establishes which material later starts expect.
// No signal is sent to a command whose completion is unknown.
func installTLSFile(ctx context.Context, ctr testcontainers.Container, listener *tlsListener, config *TLSConfig) error {
	staged := rgwTLSFile + "." + uuid.NewString()
	if err := ctr.CopyToContainer(ctx, rgwTLSFileContent(config), staged, 0o600); err != nil {
		return fmt.Errorf("copy the RGW TLS certificate: %w", servicehook.ClassifyExec(ctx, err))
	}
	pending := &tlsInstallation{container: ctr, previous: listener.material(), next: config, receipt: staged + ".done"}
	listener.mu.Lock()
	listener.pending = pending
	listener.mu.Unlock()
	_, err := servicehook.Command(ctx, ctr, "sh", "-c", rgwTLSInstall, "rgw-tls-install", staged, rgwTLSFile, pending.receipt)
	if err == nil {
		listener.mu.Lock()
		listener.config, listener.pending = config, nil
		listener.mu.Unlock()
		return nil
	}
	recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	return errors.Join(fmt.Errorf("install the RGW TLS certificate: %w", err), listener.reconcile(recovery))
}

// S3SecureEndpoint returns the native HTTPS listener's mapped or selected host
// endpoint. It returns an error when TLS was not configured. This method does
// not disable certificate verification or alter application TLS settings.
//
//purpose:handoff
func (g *Gateway) S3SecureEndpoint(ctx context.Context) (string, error) {
	if g == nil || g.Container == nil || g.tlsPort == 0 {
		return "", servicehook.Invalid(errors.New("RGW native TLS listener is not configured"))
	}
	if g.publicAddress != "" && g.publicAddress != "127.0.0.1" {
		return "https://" + net.JoinHostPort(g.publicAddress, strconv.Itoa(g.tlsPort)), nil
	}
	endpoint, err := g.PortEndpoint(ctx, strconv.Itoa(g.tlsPort)+"/tcp", "https")
	return endpoint, faulthook.ClassifyDocker(ctx, err)
}

// The startup probe verifies private socket ownership and the exact configured
// certificate fingerprint. This is certificate pinning for readiness only;
// application tests verify the CA and DNS/IP SAN using their ordinary TLS client.
// Each wait reads the fingerprint that listener expects at that start.
func tlsReadiness(c *ceph.Container, facts ceph.ClusterFacts, port int, listener *tlsListener) *wait.NopStrategy {
	return wait.ForNop(func(ctx context.Context, target wait.StrategyTarget) error {
		if err := listener.reconcile(ctx); err != nil {
			return err
		}
		probe := rgwTLSProbe{cluster: c, facts: facts, port: strconv.Itoa(port), fingerprint: listener.fingerprint()}
		ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
		defer cancel()
		ticker := time.NewTicker(150 * time.Millisecond)
		defer ticker.Stop()
		address, err := probe.address(ctx, target)
		if err != nil {
			return err
		}
		for {
			retry, err := probe.attempt(ctx, target, address)
			if err != nil {
				return err
			}
			if retry == nil {
				return nil
			}
			select {
			case <-ctx.Done():
				return errors.Join(ctx.Err(), retry)
			case <-ticker.C:
			}
		}
	}).WithStartupTimeout(servicehook.StartupTimeout(c))
}

// rgwTLSProbe is one gateway's TLS readiness check: the listener port and the
// SHA-256 fingerprint of the configured leaf certificate.
type rgwTLSProbe struct {
	cluster           *ceph.Container
	facts             ceph.ClusterFacts
	port, fingerprint string
}

// address is where the cluster's CLI container reaches the listener: the
// public address on the host network, otherwise the gateway's address on the
// cluster network.
func (p rgwTLSProbe) address(ctx context.Context, target wait.StrategyTarget) (string, error) {
	if p.facts.UsesHostNetwork {
		return p.facts.PublicAddress, nil
	}
	info, err := target.Inspect(ctx)
	if err != nil {
		return "", err
	}
	if info == nil || info.NetworkSettings == nil {
		return "", errors.New("RGW TLS network is absent")
	}
	endpoint := info.NetworkSettings.Networks[p.facts.NetworkName]
	if endpoint == nil || !endpoint.IPAddress.IsValid() {
		return "", errors.New("RGW TLS public network address is absent")
	}
	return endpoint.IPAddress.String(), nil
}

// attempt runs one probe. A stopped gateway or a failed inspection is fatal
// (err); a listener not yet owned by RGW or not yet serving the pinned
// certificate is worth retrying (retry). Both nil means ready.
func (p rgwTLSProbe) attempt(ctx context.Context, target wait.StrategyTarget, address string) (retry, err error) {
	state, err := target.State(ctx)
	if err != nil {
		return nil, err
	}
	if state == nil || !state.Running {
		return nil, errors.New("RGW stopped before owning its TLS listener")
	}
	code, reader, err := target.Exec(ctx, []string{"sh", "-c", rgwOwnsListener, "rgw-tls-listener", p.port})
	if err != nil {
		return nil, err
	}
	if reader != nil {
		if _, err := io.Copy(io.Discard, reader); err != nil {
			return nil, err
		}
	}
	if code != 0 {
		return errors.New("RGW does not yet own its TLS listener"), nil
	}
	if _, err := servicehook.Command(ctx, servicehook.CLI(p.cluster), "python3", "-I", "-c", rgwTLSReady, address, p.port, p.fingerprint); err != nil {
		return err, nil
	}
	return nil, nil
}

const rgwTLSReady = `import hashlib, socket, ssl, sys
context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
context.check_hostname=False
context.verify_mode=ssl.CERT_NONE
with socket.create_connection((sys.argv[1],int(sys.argv[2])),timeout=2) as raw:
    with context.wrap_socket(raw,server_hostname=sys.argv[1]) as stream:
        assert hashlib.sha256(stream.getpeercert(binary_form=True)).hexdigest()==sys.argv[3], 'unexpected TLS certificate'
        stream.sendall(b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n')
        status=stream.recv(4096).split(b'\r\n',1)[0].split()
        assert len(status)>=2 and status[1] in (b'200',b'403'), 'HTTPS listener not ready'
`
