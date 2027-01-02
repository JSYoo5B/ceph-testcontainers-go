package ceph

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Called before native allocation, without the topology owner held. A non-nil
// partial allocator remains owned even when reservation or its context fails.
func (c *Container) reserveTrackedHostPorts(ctx context.Context, count int) (*hostPortLease, error) {
	return c.reserveTrackedHostPortsWith(ctx, count, func(ctx context.Context, image, address string, count int, timeout time.Duration) (*hostPortLease, error) {
		return reserveHostPorts(ctx, image, address, count, timeout, c.startup.ownedLabel())
	})
}

// The callback seam is private; production always uses reserveHostPorts. The
// owner is obtained before the callback so termination cannot miss publication.
func (c *Container) reserveTrackedHostPortsWith(ctx context.Context, count int, reserve func(context.Context, string, string, int, time.Duration) (*hostPortLease, error)) (*hostPortLease, error) {
	if c == nil {
		return nil, invalid(errors.New("ceph cluster is unavailable"))
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	// Do not gate the publication on ctx: the native allocator now exists.
	lease, err := reserveAndTrack(func(lease *hostPortLease) { c.portLeases.track(lease) }, func() (*hostPortLease, error) {
		return reserve(ctx, c.settings.essentialImage, c.staticFacts().PublicAddress, count, c.settings.startupTimeout)
	})
	return lease, errors.Join(err, ctx.Err())
}

// reserveAndTrack is the one reserve-and-track rule: it publishes through
// track whatever lease reserve returns, also with an error, because the
// allocator may exist then and Terminate must find it, and it refuses a
// reservation that returns neither a lease nor an error.
func reserveAndTrack(track func(*hostPortLease), reserve func() (*hostPortLease, error)) (*hostPortLease, error) {
	lease, err := reserve()
	track(lease)
	if lease == nil && err == nil {
		err = errors.New("host port reservation returned no lease")
	}
	return lease, err
}

const hostPortLeasePrefix = "TC_CEPH_HOST_PORT_LEASE "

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
//
//go:embed internal/scripts/host_port_allocator.py
var hostPortAllocatorScript string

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
	if err := clusterutil.LockMutex(ctx, &lease.mu); err != nil {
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
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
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
