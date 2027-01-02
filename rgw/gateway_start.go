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
	ctr, port, tlsPort, err := startNamedDaemon(ctx, c, facts, config, listener, reserved, opts...)
	var rgw *Gateway
	if ctr != nil {
		rgw = newGateway(c, ctr, config, port, tlsPort, listener, facts.PublicAddress, facts.NetworkName)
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

func namedDaemonOptions(c *ceph.Container, facts ceph.ClusterFacts, port, tlsPort int, config Config, listener *tlsListener) []testcontainers.ContainerCustomizer {
	// The HTTP and the TLS wait share one startup timeout.
	timeout := servicehook.StartupTimeout(c)
	opts := []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("/bin/sh", "/tc/rgw.sh"),
		testcontainers.WithCmd(),
		testcontainers.WithFiles(servicehook.ScriptFile("rgw")),
		testcontainers.WithEnv(map[string]string{"CEPH_RGW_PORT": strconv.Itoa(port), "CEPH_RGW_REALM": config.Realm, "CEPH_RGW_ZONEGROUP": config.Zonegroup, "CEPH_RGW_ZONE": config.Zone}),
	}
	if config.TLS != nil {
		opts = append(opts, rgwTLSOptions(tlsPort, config.TLS)...)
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
			opts = append(opts, testcontainers.WithExposedPorts("7481/tcp"))
		}
		opts = append(opts, testcontainers.WithExposedPorts("7480/tcp"),
			clusterutil.WaitReady(timeout, wait.ForHTTP("/").WithPort("7480/tcp").
				WithStatusCodeMatcher(func(status int) bool { return status == http.StatusOK || status == http.StatusForbidden })))
		if config.TLS != nil {
			opts = append(opts, clusterutil.AlsoWaitReady(timeout, tlsReadiness(c, facts, tlsPort, listener)))
		}
		return opts
	}
	endpoint := net.JoinHostPort(facts.PublicAddress, strconv.Itoa(port))
	// The control-plane executor (essential image) supplies Python for the HTTP
	// probe. For this probe alone the gateway needs only the shell and core utilities already
	// used by its bootstrap scripts.
	opts = append(opts,
		testcontainers.WithEnv(map[string]string{"CEPH_RGW_ENDPOINT": endpoint}),
		clusterutil.WaitReady(timeout, hostReadiness(c, port, endpoint)),
	)
	if config.TLS != nil {
		opts = append(opts, testcontainers.WithEnv(map[string]string{"CEPH_RGW_TLS_ENDPOINT": net.JoinHostPort(facts.PublicAddress, strconv.Itoa(tlsPort))}),
			clusterutil.AlsoWaitReady(timeout, tlsReadiness(c, facts, tlsPort, listener)))
	}
	return opts
}

func startNamedDaemon(ctx context.Context, c *ceph.Container, facts ceph.ClusterFacts, config Config, listener *tlsListener, reserved *hostPortReservation, customizers ...testcontainers.ContainerCustomizer) (testcontainers.Container, int, int, error) {
	serviceName := rgwServiceName(config)
	if !facts.UsesHostNetwork {
		if reserved != nil {
			return nil, 0, 0, servicehook.Invalid(errors.New("a reserved RGW host port needs a host-network cluster"))
		}
		tlsPort := 0
		if config.TLS != nil {
			tlsPort = 7481
		}
		opts := append(namedDaemonOptions(c, facts, 7480, tlsPort, config, listener), customizers...)
		ctr, err := servicehook.StartService(ctx, c, serviceName, servicehook.ServiceImage(c, "rgw"), opts...)
		return ctr, 7480, tlsPort, err
	}
	if reserved != nil {
		if config.TLS != nil {
			return nil, 0, 0, servicehook.Invalid(errors.New("a reserved RGW host port serves plain HTTP only"))
		}
		ports, release, err := reserved.take()
		if err != nil {
			return nil, 0, 0, err
		}
		ctr, port, tlsPort, _, err := startHostAttempt(ctx, c, facts, config, listener, ports, release, customizers...)
		return ctr, port, tlsPort, err
	}
	for attempt := 0; attempt < servicehook.HostPortAttempts(); attempt++ {
		count := 1
		if config.TLS != nil {
			count = 2
		}
		ports, release, err := servicehook.ReserveHostPorts(ctx, c, count)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("reserve RGW host port: %w", err)
		}
		ctr, port, tlsPort, conflict, err := startHostAttempt(ctx, c, facts, config, listener, ports, release, customizers...)
		if err == nil || !conflict || attempt+1 == servicehook.HostPortAttempts() || ctx.Err() != nil {
			return ctr, port, tlsPort, err
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		cleanupErr := discardNamedAttempt(cleanupCtx, c, serviceName, ctr)
		cancel()
		if cleanupErr != nil {
			return ctr, port, tlsPort, errors.Join(err, cleanupErr)
		}
	}
	return nil, 0, 0, errors.New("RGW host port attempts exhausted")
}

// startHostAttempt creates a host gateway on ports while their reservation
// still holds them, releases them immediately before Start, minimizing the
// unavoidable bind race, and starts it. conflict reports a Start that failed
// because another process took the port.
func startHostAttempt(ctx context.Context, c *ceph.Container, facts ceph.ClusterFacts, config Config, listener *tlsListener, ports []int, release func(context.Context) error, customizers ...testcontainers.ContainerCustomizer) (testcontainers.Container, int, int, bool, error) {
	port := ports[0]
	tlsPort := 0
	if config.TLS != nil {
		tlsPort = ports[1]
	}
	opts := append(namedDaemonOptions(c, facts, port, tlsPort, config, listener), customizers...)
	opts = append(opts, testcontainers.WithNoStart())
	ctr, createErr := servicehook.StartService(ctx, c, rgwServiceName(config), servicehook.ServiceImage(c, "rgw"), opts...)
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	releaseErr := release(cleanupCtx)
	cancel()
	if createErr != nil || releaseErr != nil {
		return ctr, port, tlsPort, false, errors.Join(createErr, releaseErr)
	}
	if err := ctr.Start(ctx); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		conflict := servicehook.IsPortConflict(cleanupCtx, ctr)
		cancel()
		return ctr, port, tlsPort, conflict, servicehook.StartupContext(ctx, rgwServiceName(config), ctr,
			fmt.Errorf("start RGW on host port %d: %w", port, err))
	}
	return ctr, port, tlsPort, false, nil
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
