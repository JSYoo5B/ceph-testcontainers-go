package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const hostPortLeasePrefix = "TC_CEPH_HOST_PORT_LEASE "

// ErrHostNetworkUnavailable reports that host mode cannot serve native clients
// in the test process: the engine does not run Linux containers, the selected
// address is not assigned on the Docker host, or the first MON's advertised
// endpoint is not reachable from this process. Run returns it before creating
// MGR/OSD daemons; later MON/RGW port reservations may also return it. It
// belongs to ErrEnvironmentUnavailable.
var ErrHostNetworkUnavailable error = &categoryError{text: "ceph host network is unavailable to the test process", kind: ErrEnvironmentUnavailable}

// A msgr2 listener sends this banner before reading from the peer.
const monitorBanner = "ceph v2\n"

const (
	hostProbeWindow = 5 * time.Second
	hostProbeDial   = 2 * time.Second
	hostProbeRetry  = 200 * time.Millisecond
)

// The sockets live in the Docker engine's host network namespace, which may
// differ from the Go process's namespace. Keep every socket open until the
// caller creates its daemon container and explicitly releases the lease. The
// second argument is a port count, for ports the kernel chooses, or a JSON list
// of the exact ports to take. An exact port may still have connections of its
// previous listener in TIME_WAIT, which SO_REUSEADDR admits; a listening socket
// on it still makes the bind fail. An optional third argument is a banner
// that the first socket sends to each connection it accepts, as a listener
// used by preflight and the first MON reservation. Let the probe close
// first so TIME_WAIT does not prevent an immediate bind on the leased port.
//
// SIGTERM stays blocked in every thread and the main thread takes it with
// sigwait. A Python handler would only run between bytecodes, so a signal that
// arrives just before a blocking accept or sleep would not end the process.
const hostPortAllocatorScript = `import ipaddress, json, signal, socket, sys, threading
signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGTERM])
address, spec = sys.argv[1], json.loads(sys.argv[2])
banner = sys.argv[3].encode() if len(sys.argv) > 3 else None
wanted = [0] * spec if isinstance(spec, int) else spec
family = socket.AF_INET6 if ipaddress.ip_address(address).version == 6 else socket.AF_INET
sockets = []
for port in wanted:
    candidate = socket.socket(family, socket.SOCK_STREAM)
    if family == socket.AF_INET6:
        candidate.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
    if port:
        candidate.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    candidate.bind((address, port))
    candidate.listen(1)
    sockets.append(candidate)
def answer():
    while True:
        conn, _ = sockets[0].accept()
        try:
            conn.sendall(banner)
            conn.settimeout(2)
            conn.recv(1)
        except OSError:
            pass
        conn.close()
if banner is not None:
    threading.Thread(target=answer, daemon=True).start()
print('TC_CEPH_HOST_PORT_LEASE ' + json.dumps([candidate.getsockname()[1] for candidate in sockets]), flush=True)
signal.sigwait([signal.SIGTERM])
`

type hostPortLease struct {
	Ports []int
	mu    sync.Mutex
	ctr   testcontainers.Container
}

// Release closes all reservations by removing their allocator container. A
// failed removal remains retryable; ports must not be used until it succeeds.
func (lease *hostPortLease) Release(ctx context.Context) error {
	if lease == nil {
		return nil
	}
	if err := lockTopologyMutex(ctx, &lease.mu); err != nil {
		return err
	}
	defer lease.mu.Unlock()
	if lease.ctr == nil {
		return nil
	}
	if err := lease.ctr.Terminate(ctx); err != nil && !onlyMissingHostResource(err) {
		return fmt.Errorf("release host port reservations: %w", err)
	}
	lease.ctr = nil
	return nil
}

// A timed-out removal may have succeeded on the Docker host. Its retry can
// report NotFound. Accept only wholly missing resources, preserving unrelated
// errors joined by Terminate hooks or SDK cleanup. Inspect joins before SDK
// wrapper classifiers, which could otherwise hide a non-missing child.
func onlyMissingHostResource(err error) bool {
	if err == nil {
		return true
	}
	for current := err; current != nil; current = errors.Unwrap(current) {
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			hasChild := false
			for _, child := range joined.Unwrap() {
				if child == nil {
					continue
				}
				hasChild = true
				if !onlyMissingHostResource(child) {
					return false
				}
			}
			return hasChild
		}
	}
	return errdefs.IsNotFound(err)
}

func reserveHostPorts(ctx context.Context, image, address string, count int, timeout time.Duration, opts ...testcontainers.ContainerCustomizer) (*hostPortLease, error) {
	if count <= 0 {
		return nil, errors.New("host port reservation requires a positive count")
	}
	return reserveHostPortSpec(ctx, image, address, strconv.Itoa(count), "", count, nil, timeout, opts...)
}

// reserveMonitorPorts handles kernel-selected ports only. Replacements
// reserve exact ports separately. Probe the first MON's lease before either
// storage mode creates a container, then still verify the live MON at startup.
func reserveMonitorPorts(ctx context.Context, probeLease bool, image, address string, count int, timeout time.Duration, opts ...testcontainers.ContainerCustomizer) (*hostPortLease, error) {
	if !probeLease {
		return reserveHostPorts(ctx, image, address, count, timeout, opts...)
	}
	banner := uuid.NewString()
	lease, err := reserveHostPortSpec(ctx, image, address, strconv.Itoa(count), banner, count, nil, timeout, opts...)
	if err != nil {
		return lease, err
	}
	lease, err = verifyMonitorLease(ctx, lease, address, banner)
	if errors.Is(err, ErrHostNetworkUnavailable) {
		err = fmt.Errorf("%w; %s", err, hostNetworkHint(ctx, address))
	}
	return lease, err
}

func verifyMonitorLease(ctx context.Context, lease *hostPortLease, address, banner string) (*hostPortLease, error) {
	endpoint := net.JoinHostPort(address, strconv.Itoa(lease.Ports[0]))
	if err := probeBanner(ctx, endpoint, banner, hostProbeWindow); err != nil {
		if ctx.Err() != nil {
			return cleanupFailedHostPortLease(lease, ctx.Err())
		}
		return cleanupFailedHostPortLease(lease, fmt.Errorf("%w: first MON port reservation %s: %w", ErrHostNetworkUnavailable, endpoint, err))
	}
	return lease, nil
}

// reserveExactHostPorts takes exactly ports on address, in that order, and
// fails when any of them is in use. It is the hold on the ports a replaced MON
// listened on (ceph/internal/monstore/address.go).
func reserveExactHostPorts(ctx context.Context, image, address string, ports []int, timeout time.Duration, opts ...testcontainers.ContainerCustomizer) (*hostPortLease, error) {
	seen := map[int]bool{}
	for _, port := range ports {
		if port < 1 || port > 65535 || seen[port] {
			return nil, fmt.Errorf("host port reservation requires distinct ports in 1-65535, got %v", ports)
		}
		seen[port] = true
	}
	if len(ports) == 0 {
		return nil, errors.New("host port reservation requires at least one port")
	}
	spec, err := json.Marshal(ports)
	if err != nil {
		return nil, err
	}
	return reserveHostPortSpec(ctx, image, address, string(spec), "", len(ports), ports, timeout, opts...)
}

// hostPortAllocatorOptions is the container recipe of the allocator that
// reserveHostPortSpec starts.
func hostPortAllocatorOptions(address, spec, banner string, timeout time.Duration) []testcontainers.ContainerCustomizer {
	argv := []string{"-u", "-c", hostPortAllocatorScript, address, spec}
	if banner != "" {
		argv = append(argv, banner)
	}
	return []testcontainers.ContainerCustomizer{
		hostContainerCustomizer(address),
		testcontainers.WithEntrypoint("python3"),
		testcontainers.WithCmd(argv...),
		clusterutil.WaitReady(timeout, wait.ForLog(hostPortLeasePrefix)),
	}
}

// reserveHostPortSpec takes the ports of spec on address. A non-empty
// banner makes the first port answer each connection with it.
func reserveHostPortSpec(ctx context.Context, image, address, spec, banner string, count int, exact []int, timeout time.Duration, opts ...testcontainers.ContainerCustomizer) (*hostPortLease, error) {
	if strings.TrimSpace(image) == "" || timeout <= 0 {
		return nil, errors.New("host port reservation requires an image and a positive timeout")
	}
	if err := validateHostAllocatorAddress(address); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ctr, err := testcontainers.Run(ctx, image, append(hostPortAllocatorOptions(address, spec, banner, timeout), opts...)...)
	lease := &hostPortLease{ctr: ctr}
	if err != nil {
		var started testcontainers.Container
		if ctr != nil {
			started = ctr
		}
		return cleanupFailedHostPortLease(lease, allocatorFailure(ctx, started, address, err))
	}
	logs, err := ctr.Logs(ctx)
	if err != nil {
		return cleanupFailedHostPortLease(lease, fmt.Errorf("read host port reservations: %w", classifyDocker(ctx, err)))
	}
	output, err := io.ReadAll(logs)
	_ = logs.Close()
	if err != nil {
		err = classifyDocker(ctx, err)
	} else {
		lease.Ports, err = parseHostPortLease(output, count)
	}
	if err == nil && exact != nil && !slices.Equal(lease.Ports, exact) {
		err = fmt.Errorf("allocator took ports %v, requested %v", lease.Ports, exact)
	}
	if err != nil {
		return cleanupFailedHostPortLease(lease, fmt.Errorf("decode host port reservations: %w", err))
	}
	return lease, nil
}

// The allocator exits before readiness when the address is not assigned on the
// Docker host. Report that as an environment mismatch, not a generic exit.
func allocatorFailure(runCtx context.Context, ctr testcontainers.Container, address string, cause error) error {
	// Run includes customizers and the log wait. A plain exit from the
	// allocator says nothing about engine availability.
	if runCtx.Err() != nil || mobycl.IsErrConnectionFailed(cause) || errdefs.Resolve(cause) != errdefs.ErrUnknown || errors.As(cause, new(*net.OpError)) {
		cause = classifyDispatched(runCtx, cause)
	}
	err := fmt.Errorf("reserve host ports on %s: %w", address, cause)
	if ctr == nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	logs, logErr := ctr.Logs(ctx)
	if logErr != nil {
		return err
	}
	output, _ := io.ReadAll(logs)
	_ = logs.Close()
	if strings.Contains(string(output), "Cannot assign requested address") {
		return fmt.Errorf("%w: address %s is not assigned on the Docker host: %w", ErrHostNetworkUnavailable, address, err)
	}
	return err
}

func cleanupFailedHostPortLease(lease *hostPortLease, cause error) (*hostPortLease, error) {
	// The reservation context may already be canceled. Cleanup needs its own
	// bound; return ownership if removal fails so the caller can retry it.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := lease.Release(ctx); err != nil {
		return lease, errors.Join(cause, err)
	}
	return nil, cause
}

func parseHostPortLease(output []byte, count int) ([]int, error) {
	for _, line := range strings.Split(string(output), "\n") {
		if !strings.HasPrefix(line, hostPortLeasePrefix) {
			continue
		}
		var ports []int
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, hostPortLeasePrefix)), &ports); err != nil {
			return nil, err
		}
		if len(ports) != count {
			return nil, fmt.Errorf("allocator returned %d ports, expected %d", len(ports), count)
		}
		seen := make(map[int]bool, count)
		for _, port := range ports {
			if port <= 0 || port > 65535 || seen[port] {
				return nil, fmt.Errorf("allocator returned an invalid or repeated port: %d", port)
			}
			seen[port] = true
		}
		return ports, nil
	}
	return nil, errors.New("allocator readiness output has no port lease")
}

func validateHostAllocatorAddress(address string) error {
	ip := net.ParseIP(address)
	if ip == nil || !(ip.IsGlobalUnicast() || ip.IsLoopback() || ip.IsLinkLocalUnicast()) {
		return invalid(fmt.Errorf("host network public address must be a concrete unicast IP: %q", address))
	}
	return nil
}

// Apply after the cluster's bridge defaults. Preserve unrelated modifiers but
// remove port publishing and network attachments, which conflict with host mode.
func hostContainerCustomizer(address string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		if err := validateHostAllocatorAddress(address); err != nil {
			return err
		}
		req.Networks = nil
		req.NetworkAliases = nil
		req.NetworkMode = ""
		req.ExposedPorts = nil
		previousConfig := req.ConfigModifier
		req.ConfigModifier = func(config *container.Config) {
			if previousConfig != nil {
				previousConfig(config)
			}
			config.ExposedPorts = nil
		}
		previousHostConfig := req.HostConfigModifier
		req.HostConfigModifier = func(config *container.HostConfig) {
			if previousHostConfig != nil {
				previousHostConfig(config)
			}
			config.NetworkMode = "host"
			config.PortBindings = nil
			config.PublishAllPorts = false
		}
		return nil
	}
}

// checkHostNetworkEngine rejects engines that do not run Linux containers,
// before any cluster resource is created.
func checkHostNetworkEngine(ctx context.Context) error {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return classifyDocker(ctx, fmt.Errorf("inspect Docker engine for host network mode: %w", err))
	}
	defer func() { _ = docker.Close() }()
	info, err := docker.Info(ctx, mobycl.InfoOptions{})
	if err != nil {
		return classifyDocker(ctx, fmt.Errorf("inspect Docker engine for host network mode: %w", err))
	}
	if info.Info.OSType != "linux" {
		return fmt.Errorf("%w: Docker engine runs %q containers, host network mode requires a Linux engine", ErrHostNetworkUnavailable, info.Info.OSType)
	}
	return nil
}

// verifyHostMonitor connects from the test process to the advertised MON
// endpoint, as a native client would. Docker Desktop may forward host-mode
// ports asynchronously, so a refused, timed-out or bannerless connection is
// retried within a window. A different banner fails at once.
func verifyHostMonitor(ctx context.Context, address string, port int) error {
	endpoint := net.JoinHostPort(address, strconv.Itoa(port))
	if err := probeBanner(ctx, endpoint, monitorBanner, hostProbeWindow); err != nil {
		return fmt.Errorf("%w: MON %s: %w; %s", ErrHostNetworkUnavailable, endpoint, err, hostNetworkHint(ctx, address))
	}
	return nil
}

var errForeignResponder = errors.New("another process answered")

// probeBanner connects to endpoint until it sends banner or window or ctx
// ends. The error then names the failure of the last attempt and, when that
// attempt was cut short, of the one before it.
func probeBanner(ctx context.Context, endpoint, banner string, window time.Duration) error {
	dialer := net.Dialer{Timeout: hostProbeDial}
	return probeBannerOver(ctx, func(ctx context.Context) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", endpoint)
	}, banner, window)
}

// probeBannerOver is probeBanner over the connections that dial opens.
func probeBannerOver(ctx context.Context, dial func(context.Context) (net.Conn, error), banner string, window time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, window)
	defer cancel()
	var last error
	for {
		previous := last
		conn, err := dial(ctx)
		if err == nil {
			last = readBanner(ctx, conn, banner)
			_ = conn.Close()
			if last == nil || errors.Is(last, errForeignResponder) {
				if err := ctx.Err(); err != nil {
					return err
				}
				return last
			}
		} else {
			last = err
		}
		if previous != nil && waitEnded(ctx) {
			// Only the text is kept: a dial timeout of the earlier attempt must
			// not make a canceled probe match context.DeadlineExceeded.
			last = fmt.Errorf("%w; the attempt before: %v", last, previous)
		}
		select {
		case <-ctx.Done():
			if errors.Is(last, ctx.Err()) {
				return fmt.Errorf("not reachable within %s: %w", window, last)
			}
			return fmt.Errorf("not reachable within %s: %w (%w)", window, ctx.Err(), last)
		case <-time.After(hostProbeRetry):
		}
	}
}

func readBanner(ctx context.Context, conn net.Conn, banner string) error {
	deadline := time.Now().Add(hostProbeDial)
	probeDeadline, bounded := ctx.Deadline()
	if bounded && probeDeadline.Before(deadline) {
		deadline = probeDeadline
	}
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	got := make([]byte, len(banner))
	n, err := io.ReadFull(conn, got)
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	if bounded && !time.Now().Before(probeDeadline) {
		return context.DeadlineExceeded
	}
	if n > 0 && string(got[:n]) != banner[:n] {
		return fmt.Errorf("%w: %q", errForeignResponder, got[:n])
	}
	if err != nil {
		// A port forwarder may accept and then close while its backend is absent.
		return fmt.Errorf("no Ceph banner: %w", err)
	}
	return nil
}

func hostNetworkHint(ctx context.Context, address string) string {
	// Host discovery caches its first result process-wide. A diagnostic after
	// the caller's deadline cannot learn engine state and must not cache that
	// ended context as the failure of a future healthy operation.
	if ctx.Err() != nil {
		return describeHostNetworkFailure("", "", address, "")
	}
	var operatingSystem, daemonHost string
	if docker, err := testcontainers.NewDockerClientWithOpts(ctx); err == nil {
		if info, err := docker.Info(ctx, mobycl.InfoOptions{}); err == nil {
			operatingSystem = info.Info.OperatingSystem
		}
		daemonHost = docker.DaemonHost()
		_ = docker.Close()
	}
	return describeHostNetworkFailure(operatingSystem, daemonHost, address, os.Getenv("TESTCONTAINERS_HOST_OVERRIDE"))
}

func describeHostNetworkFailure(operatingSystem, daemonHost, address, override string) string {
	local := strings.HasPrefix(daemonHost, "unix://") || strings.HasPrefix(daemonHost, "npipe://")
	loopback := net.ParseIP(address).IsLoopback()
	switch {
	case strings.Contains(operatingSystem, "Docker Desktop") && loopback:
		return "Docker Desktop forwards host-mode ports only with host networking enabled (Settings > Resources > Network)"
	case strings.Contains(operatingSystem, "Docker Desktop"):
		return "Docker Desktop forwards host-mode ports only to this machine's loopback; omit NetworkConfig.WithHostAddress to use 127.0.0.1"
	case strings.HasPrefix(daemonHost, "unix://") && loopback && override != "" && !strings.EqualFold(override, "localhost") && !net.ParseIP(strings.Trim(override, "[]")).IsLoopback():
		return "the Unix socket may be forwarded to a remote engine; select an engine address reachable from this process with NetworkConfig.WithHostAddress"
	case daemonHost != "" && !local && loopback:
		return fmt.Sprintf("Docker daemon %s is remote; select its address reachable from this process with NetworkConfig.WithHostAddress", daemonHost)
	default:
		return "the test process must reach the Docker host's network; a process inside a bridge container cannot reach host-mode daemons"
	}
}

// A lease cannot make release -> daemon start atomic. Retry that narrow race
// only when the daemon actually exits with a socket address-in-use error.
func isPortConflict(ctx context.Context, ctr testcontainers.Container) bool {
	if ctr == nil {
		return false
	}
	state, err := ctr.State(ctx)
	if err != nil || state == nil || state.Running || state.Restarting || state.OOMKilled || state.ExitCode == 0 || state.Status != "exited" {
		return false
	}
	logs, err := ctr.Logs(ctx)
	if err != nil {
		return false
	}
	defer func() { _ = logs.Close() }()
	output, err := io.ReadAll(logs)
	if err != nil {
		return false
	}
	for _, line := range strings.Split(strings.ToLower(string(output)), "\n") {
		if strings.Contains(line, "eaddrinuse") {
			return true
		}
		if strings.Contains(line, "bind") && (strings.Contains(line, "address already in use") || strings.Contains(line, "(98)")) {
			return true
		}
		if strings.Contains(line, "address already in use") && strings.Contains(line, "(98)") {
			return true
		}
	}
	return false
}
