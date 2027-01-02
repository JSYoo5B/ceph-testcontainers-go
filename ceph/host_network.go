package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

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
