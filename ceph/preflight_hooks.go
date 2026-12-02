package ceph

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// preflightHooks gives ceph/preflight the checks of Run that it repeats
// before a cluster exists: the host address rule, the host port reservation
// and the banner probe of host networking, the address rule of the bootstrap
// scripts with the classification of their refusals, and the confinement of
// the zone routers and route agents. Its methods are exported only so that
// ceph/preflight can call them through an interface; the type itself is
// unexported and never appears in a public package.
type preflightHooks struct{}

func init() {
	hookreg.Preflight = preflightHooks{}
}

// HostAddress applies the rule of NetworkConfig.WithHostAddress.
func (preflightHooks) HostAddress(address string) (string, error) {
	return hostAddressRule(address)
}

// ReserveHostPort reserves one port that the kernel chooses on address, in
// a host-network container of image with opts, as Run reserves its daemons'
// ports, and makes it answer each connection with banner. The release
// removes the container; it is returned whenever a container was created.
// An address that is not assigned on the Docker host is
// ErrHostNetworkUnavailable.
func (preflightHooks) ReserveHostPort(ctx context.Context, image, address, banner string, timeout time.Duration, opts ...testcontainers.ContainerCustomizer) (int, string, func(context.Context) error, error) {
	lease, err := reserveHostPortSpec(ctx, image, address, "1", banner, 1, nil, timeout, opts...)
	if lease == nil {
		return 0, "", nil, err
	}
	var id string
	if lease.ctr != nil {
		id = lease.ctr.GetContainerID()
	}
	var port int
	if len(lease.Ports) == 1 {
		port = lease.Ports[0]
	}
	return port, id, lease.Release, err
}

// ProbeHostBanner connects from this process to port on address and reads
// banner, with the retries and the window of the first MON's verification.
// A connection that another process answered is ForeignResponder; ctx's end
// is kept.
func (preflightHooks) ProbeHostBanner(ctx context.Context, address string, port int, banner string) error {
	return probeBanner(ctx, net.JoinHostPort(address, strconv.Itoa(port)), banner, hostProbeWindow)
}

// ForeignResponder reports whether ProbeHostBanner's err is a connection
// that answered with another banner.
func (preflightHooks) ForeignResponder(err error) bool {
	return errors.Is(err, errForeignResponder)
}

// AddressArgv is the command that prints this container's address of family
// (ipv4, ipv6 or ipv4-mapped) by the rule of the MON bootstrap scripts, or
// refuses as they do.
func (preflightHooks) AddressArgv(family string) ([]string, error) {
	data, err := scripts.ReadFile("internal/scripts/mon.sh")
	if err != nil {
		return nil, err
	}
	_, rest, found := strings.Cut(string(data), "# BEGIN mon-address")
	block, _, closed := strings.Cut(rest, "# END mon-address")
	if !found || !closed {
		return nil, errors.New("mon.sh has no mon-address block")
	}
	return []string{"sh", "-c", block + "messenger_address \"$1\"\n", "sh", family}, nil
}

// BootstrapToolsArgv runs the first MON's image-tool lookup without starting
// its bootstrap. The block and refusal format are the operation's own.
func (preflightHooks) BootstrapToolsArgv() ([]string, error) {
	data, err := scripts.ReadFile("internal/scripts/mon.sh")
	if err != nil {
		return nil, err
	}
	_, rest, found := strings.Cut(string(data), "# BEGIN image-tools")
	block, _, closed := strings.Cut(rest, "# END image-tools")
	if !found || !closed {
		return nil, errors.New("mon.sh has no image-tools block")
	}
	return []string{"/bin/sh", "-c", "fail() { echo \"tc-ceph: $*\" >&2; exit 2; }\n" + block}, nil
}

// BootstrapRefusal classifies the refusal lines of a bootstrap script's
// output as the first MON's start does: refused reports whether there is
// one, and kind is ErrUnsupported, ErrImageCapability,
// ErrEnvironmentUnavailable or nil for an unclassified refusal.
func (preflightHooks) BootstrapRefusal(output []byte) (kind error, refused bool) {
	refusal := parseBootstrapRefusal(output)
	if refusal == nil {
		return nil, false
	}
	return refusal.kind, true
}

// ZoneRouter is the confinement of a zone router.
func (preflightHooks) ZoneRouter() testcontainers.ContainerCustomizer {
	return zoneRouterConfinement()
}

// ZoneAgent is the confinement of a route agent in networkMode.
func (preflightHooks) ZoneAgent(networkMode string) testcontainers.ContainerCustomizer {
	return zoneAgentConfinement(container.NetworkMode(networkMode))
}
