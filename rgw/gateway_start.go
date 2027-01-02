package rgw

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/google/uuid"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// startGateway starts an independently owned, named gateway. Customizers
// are applied last; preserve the required command, network and listener settings.
// A non-nil result returned with an error remains owned by the cluster for cleanup.
func startGateway(ctx context.Context, c *ceph.Container, config Config, opts ...testcontainers.ContainerCustomizer) (*Gateway, error) {
	return startGatewayOn(ctx, c, config, nil, opts...)
}

// startGatewayOn is startGateway on the host port that reserved holds, when
// it is not nil: one attempt, without moving to another port on a conflict,
// because the caller has already published that port.
func startGatewayOn(ctx context.Context, c *ceph.Container, config Config, reserved *hostPortReservation, opts ...testcontainers.ContainerCustomizer) (*Gateway, error) {
	facts, err := ceph.FactsOf(c)
	if err != nil {
		return nil, err
	}
	if facts.Images.RGW == "" {
		return nil, servicehook.Invalid(fmt.Errorf("rgw image is required before gateway setup"))
	}
	config, err = normalizeRGWConfig(config)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	listener := newTLSListener(config.TLS)
	started, err := startNamedDaemon(ctx, c, facts, config, listener, reserved, opts...)
	ctr := started.container
	var rgw *Gateway
	if ctr != nil {
		rgw = newGateway(gatewayParams{cluster: c, container: ctr, config: config, ports: started.ports, listener: listener,
			publicAddress: facts.PublicAddress, networkName: facts.NetworkName})
		// Publish after credential initialization, including partial error
		// returns. After publication the credentials change only under the
		// cluster mutex: a multisite fixture gives the gateways of its zones
		// the shared S3 key once they have started. The generic service
		// already owns the container during initialization.
		defer func() {
			servicehook.Lock(c)
			defer servicehook.Unlock(c)
			owned := servicehook.Service(c, rgwServiceName(config))
			if owned == nil || owned.GetContainerID() != ctr.GetContainerID() {
				return // Concurrent cluster cleanup already removed this service.
			}
			gateways(c).byName[config.Name] = rgw
		}()
	}
	if err != nil {
		return rgw, err
	}
	if config.SkipUserCreation {
		return rgw, nil
	}
	if rgw.AccessKey, rgw.SecretKey, err = createGatewayUser(ctx, c, ctr, config); err != nil {
		return rgw, err
	}
	return rgw, nil
}

// createGatewayUser creates the gateway's ordinary S3 test user with
// radosgw-admin in ctr, the gateway container of c, as gwbase.AdminPrefix
// runs it, and returns the user's key pair. A failure keeps its cause, ctx's
// error included, without the native output.
func createGatewayUser(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, config Config) (accessKey, secretKey string, err error) {
	argv := gwbase.AdminArgv(gwbase.Scope{Realm: config.Realm, Zonegroup: config.Zonegroup, Zone: config.Zone},
		"user", "create", "--uid", "tc-"+uuid.NewString(), "--display-name", "Testcontainers", "--format", "json")
	user, _, err := gwbase.AdminPrefix(ctx, c, ctr, 0, argv)
	if err != nil {
		return "", "", fmt.Errorf("create RGW S3 user for gateway %s: %w", config.Name, err)
	}
	return gwbase.CreatedKeyPair(user)
}

func namedDaemonOptions(c *ceph.Container, facts ceph.ClusterFacts, ports gwbase.Ports, config Config, listener *tlsListener) []testcontainers.ContainerCustomizer {
	// The HTTP and the TLS wait share one startup timeout.
	timeout := servicehook.StartupTimeout(c)
	opts := []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("/bin/sh", "/tc/rgw.sh"),
		testcontainers.WithCmd(),
		testcontainers.WithFiles(servicehook.ScriptFile("rgw")),
		testcontainers.WithEnv(map[string]string{"CEPH_RGW_PORT": strconv.Itoa(ports.HTTP), "CEPH_RGW_REALM": config.Realm, "CEPH_RGW_ZONEGROUP": config.Zonegroup, "CEPH_RGW_ZONE": config.Zone}),
	}
	if config.TLS != nil {
		opts = append(opts, rgwTLSOptions(ports.TLS, config.TLS)...)
	}
	if !facts.UsesHostNetwork {
		publicNetwork := facts.NetworkName
		// Prefer the public bridge for published S3 ports when a gateway's
		// additional peer endpoint is disconnected. Equal priorities let
		// Docker select that endpoint by its random network name instead.
		opts = append(opts, testcontainers.WithEndpointSettingsModifier(func(endpoints map[string]*dockernetwork.EndpointSettings) {
			if endpoint := endpoints[publicNetwork]; endpoint != nil {
				endpoint.GwPriority = 1
			}
		}))
		if config.TLS != nil {
			opts = append(opts, testcontainers.WithExposedPorts(tcpPort(ports.TLS)))
		}
		opts = append(opts, testcontainers.WithExposedPorts(tcpPort(ports.HTTP)),
			clusterutil.WaitReady(timeout, wait.ForHTTP("/").WithPort(tcpPort(ports.HTTP)).
				WithStatusCodeMatcher(func(status int) bool { return status == http.StatusOK || status == http.StatusForbidden })))
		if config.TLS != nil {
			opts = append(opts, clusterutil.AlsoWaitReady(timeout, tlsReadiness(c, facts, ports.TLS, listener)))
		}
		return opts
	}
	endpoint := net.JoinHostPort(facts.PublicAddress, strconv.Itoa(ports.HTTP))
	// The control-plane executor (essential image) supplies Python for the HTTP
	// probe. For this probe alone the gateway needs only the shell and core utilities already
	// used by its bootstrap scripts.
	opts = append(opts,
		testcontainers.WithEnv(map[string]string{"CEPH_RGW_ENDPOINT": endpoint}),
		clusterutil.WaitReady(timeout, hostReadiness(c, ports.HTTP, endpoint)),
	)
	if config.TLS != nil {
		opts = append(opts, testcontainers.WithEnv(map[string]string{"CEPH_RGW_TLS_ENDPOINT": net.JoinHostPort(facts.PublicAddress, strconv.Itoa(ports.TLS))}),
			clusterutil.AlsoWaitReady(timeout, tlsReadiness(c, facts, ports.TLS, listener)))
	}
	return opts
}

// tcpPort names a container port as Docker does.
func tcpPort(port int) string { return strconv.Itoa(port) + "/tcp" }

// startedDaemon is the outcome of a gateway start. With an error it still
// holds the ports that were selected and the container, when one was created.
type startedDaemon struct {
	container testcontainers.Container
	ports     gwbase.Ports
	// conflict reports a start that failed because another process took the
	// host port.
	conflict bool
}

// startNamedDaemon starts the gateway container of config: on the fixed ports
// of a bridge, on the host port that reserved holds, or on free host ports,
// which it selects again when another process takes one before the gateway.
func startNamedDaemon(ctx context.Context, c *ceph.Container, facts ceph.ClusterFacts, config Config, listener *tlsListener, reserved *hostPortReservation, customizers ...testcontainers.ContainerCustomizer) (startedDaemon, error) {
	serviceName := rgwServiceName(config)
	if !facts.UsesHostNetwork {
		if reserved != nil {
			return startedDaemon{}, servicehook.Invalid(errors.New("a reserved RGW host port needs a host-network cluster"))
		}
		started := startedDaemon{ports: gwbase.Ports{HTTP: gwbase.BridgeHTTPPort}}
		if config.TLS != nil {
			started.ports.TLS = gwbase.BridgeTLSPort
		}
		opts := append(namedDaemonOptions(c, facts, started.ports, config, listener), customizers...)
		var err error
		started.container, err = servicehook.StartService(ctx, c, serviceName, servicehook.ServiceImage(c, "rgw"), opts...)
		return started, err
	}
	if reserved != nil {
		if config.TLS != nil {
			return startedDaemon{}, servicehook.Invalid(errors.New("a reserved RGW host port serves plain HTTP only"))
		}
		ports, release, err := reserved.take()
		if err != nil {
			return startedDaemon{}, err
		}
		return startHostAttempt(ctx, c, facts, config, listener, ports, release, customizers...)
	}
	for attempt := 1; ; attempt++ {
		count := 1
		if config.TLS != nil {
			count = 2
		}
		ports, release, err := servicehook.ReserveHostPorts(ctx, c, count)
		if err != nil {
			return startedDaemon{}, fmt.Errorf("reserve RGW host port: %w", err)
		}
		started, err := startHostAttempt(ctx, c, facts, config, listener, ports, release, customizers...)
		if err == nil || !started.conflict || attempt >= servicehook.HostPortAttempts() || ctx.Err() != nil {
			return started, err
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		cleanupErr := discardNamedAttempt(cleanupCtx, c, serviceName, started.container)
		cancel()
		if cleanupErr != nil {
			return started, errors.Join(err, cleanupErr)
		}
	}
}

// startHostAttempt creates a host gateway on ports while their reservation
// still holds them, releases them immediately before Start, minimizing the
// unavoidable bind race, and starts it.
func startHostAttempt(ctx context.Context, c *ceph.Container, facts ceph.ClusterFacts, config Config, listener *tlsListener, ports []int, release func(context.Context) error, customizers ...testcontainers.ContainerCustomizer) (startedDaemon, error) {
	started := startedDaemon{ports: gwbase.Ports{HTTP: ports[0]}}
	if config.TLS != nil {
		started.ports.TLS = ports[1]
	}
	opts := append(namedDaemonOptions(c, facts, started.ports, config, listener), customizers...)
	opts = append(opts, testcontainers.WithNoStart())
	var createErr error
	started.container, createErr = servicehook.StartService(ctx, c, rgwServiceName(config), servicehook.ServiceImage(c, "rgw"), opts...)
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	releaseErr := release(cleanupCtx)
	cancel()
	if createErr != nil || releaseErr != nil {
		return started, errors.Join(createErr, releaseErr)
	}
	if err := started.container.Start(ctx); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		started.conflict = servicehook.IsPortConflict(cleanupCtx, started.container)
		cancel()
		return started, servicehook.StartupContext(ctx, rgwServiceName(config), started.container,
			fmt.Errorf("start RGW on host port %d: %w", started.ports.HTTP, err))
	}
	return started, nil
}

// hostPortReservation holds one host port of a host-network cluster for a
// gateway that starts later, so that a multisite zone can commit the
// gateway's endpoint before the gateway first serves a period. It is used
// once: by the start that takes it, or by releaseUnused.
type hostPortReservation struct {
	mu      sync.Mutex
	ports   []int
	release func(context.Context) error
	used    bool
}

// reserveGatewayPort reserves a host port for a plain-HTTP gateway of c and
// returns the peer endpoint that DaemonEndpoint returns once a gateway runs
// on it.
func reserveGatewayPort(ctx context.Context, c *ceph.Container) (*hostPortReservation, string, error) {
	facts, err := ceph.FactsOf(c)
	if err != nil {
		return nil, "", err
	}
	if !facts.UsesHostNetwork {
		return nil, "", servicehook.Invalid(errors.New("an RGW host port reservation needs a host-network cluster"))
	}
	ports, release, err := servicehook.ReserveHostPorts(ctx, c, 1)
	if err != nil {
		return nil, "", fmt.Errorf("reserve RGW host port: %w", err)
	}
	endpoint := "http://" + net.JoinHostPort(facts.PublicAddress, strconv.Itoa(ports[0]))
	return &hostPortReservation{ports: ports, release: release}, endpoint, nil
}

func (r *hostPortReservation) take() ([]int, func(context.Context) error, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.used {
		return nil, nil, servicehook.Invalid(errors.New("the RGW host port reservation was already used"))
	}
	r.used = true
	return r.ports, r.release, nil
}

// releaseUnused frees a reservation that no gateway took; after a start took it,
// it does nothing.
func (r *hostPortReservation) releaseUnused(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.used {
		return nil
	}
	r.used = true
	return r.release(ctx)
}

func discardNamedAttempt(ctx context.Context, c *ceph.Container, serviceName string, ctr testcontainers.Container) error {
	if err := ctr.Terminate(ctx); err != nil && !servicehook.OnlyMissingHostResource(err) {
		// Retain the partial service so cluster Terminate can retry cleanup.
		return fmt.Errorf("terminate conflicted RGW: %w", err)
	}
	servicehook.Lock(c)
	defer servicehook.Unlock(c)
	if owned := servicehook.Service(c, serviceName); owned != nil && owned.GetContainerID() == ctr.GetContainerID() {
		servicehook.DeleteService(c, serviceName)
	}
	return nil
}
