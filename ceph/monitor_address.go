package ceph

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	dockernetwork "github.com/moby/moby/api/types/network"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

type networkLinkClient interface {
	ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error)
	NetworkDisconnect(context.Context, string, mobycl.NetworkDisconnectOptions) (mobycl.NetworkDisconnectResult, error)
	NetworkConnect(context.Context, string, mobycl.NetworkConnectOptions) (mobycl.NetworkConnectResult, error)
	Close() error
}

// newMonitorAddressDocker opens the Docker client of the MON address hooks.
var newMonitorAddressDocker = func(ctx context.Context) (networkLinkClient, error) {
	return testcontainers.NewDockerClientWithOpts(ctx)
}

// The monmap can advertise only one family on a dual-stack bridge.
// Keep the complete restart request for each MON generation.
type monitorPins map[string]*atomic.Pointer[dockernetwork.EndpointIPAMConfig]

// keepMonitorAddress keeps a MON's bridge addresses across Stop and Start.
// The monmap records the address that the MON had when it joined, and the MON
// binds exactly that address. Docker allocates an endpoint's address when the
// container starts, so after several containers stopped, another one that
// starts first can take the MON's address, and the MON then fails to bind.
// After the first start the hooks record the endpoint. Before a later start
// of a stopped container whose endpoint has a dynamic address, they reconnect
// it with the recorded address requested explicitly, as
// NetworkInterruption.Restore does; the bridge's explicit subnet permits this.
//
// Except while retrying their own incomplete reconnect, the hooks never attach
// a detached endpoint. A network interruption stays in
// force until its owner restores it, and the MON does not start meanwhile.
// An endpoint attached with another explicit address is not replaced either.
func (n *networkState) keepMonitorAddress(network, name string) testcontainers.CustomizeRequestOption {
	if n.monitorPins == nil {
		n.monitorPins = make(monitorPins)
	}
	pin := new(atomic.Pointer[dockernetwork.EndpointIPAMConfig])
	n.monitorPins[name] = pin
	var mu sync.Mutex
	var recorded *dockernetwork.EndpointSettings
	var reconnectPending bool
	return testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
		PostReadies: []testcontainers.ContainerHook{func(ctx context.Context, ctr testcontainers.Container) error {
			if err := clusterutil.LockMutex(ctx, &mu); err != nil {
				return err
			}
			defer mu.Unlock()
			if recorded != nil {
				return nil
			}
			endpoint, err := monitorEndpoint(ctx, ctr.GetContainerID(), network, func(_ networkLinkClient, _ bool, endpoint *dockernetwork.EndpointSettings) error {
				if endpoint == nil || !endpoint.IPAddress.IsValid() {
					return fmt.Errorf("MON container is not attached to %s", network)
				}
				return nil
			})
			if err != nil {
				return fmt.Errorf("record MON address: %w", err)
			}
			recorded = dockerbridge.RestoreEndpoint(endpoint)
			pin.Store(recorded.IPAMConfig)
			return nil
		}},
		PreStarts: []testcontainers.ContainerHook{func(ctx context.Context, ctr testcontainers.Container) error {
			if err := clusterutil.LockMutex(ctx, &mu); err != nil {
				return err
			}
			defer mu.Unlock()
			if recorded == nil {
				return nil
			}
			return pinMonitorEndpoint(ctx, ctr.GetContainerID(), network, recorded, &reconnectPending)
		}},
	})
}

// pinMonitorEndpoint is the endpoint-only part of a MON restart. The
// caller serializes retries and keeps pending reconnect ownership across them.
func pinMonitorEndpoint(ctx context.Context, id, network string, recorded *dockernetwork.EndpointSettings, reconnectPending *bool) error {
	_, err := monitorEndpoint(ctx, id, network, func(docker networkLinkClient, running bool, current *dockernetwork.EndpointSettings) error {
		switch {
		case running:
			*reconnectPending = false
			// Start does nothing to a running container.
			return nil
		case current == nil && !*reconnectPending:
			return invalid(fmt.Errorf("MON container is detached from %s, as by InterruptNetwork; restore its endpoint before starting it", network))
		case current != nil && current.IPAMConfig != nil && (current.IPAMConfig.IPv4Address.IsValid() || current.IPAMConfig.IPv6Address.IsValid()):
			if current.IPAMConfig.IPv4Address == recorded.IPAMConfig.IPv4Address && current.IPAMConfig.IPv6Address == recorded.IPAMConfig.IPv6Address {
				*reconnectPending = false
				return nil
			}
			*reconnectPending = false
			return fmt.Errorf("MON endpoint on %s requests %s, not the monmap address %s", network, current.IPAMConfig.IPv4Address, recorded.IPAMConfig.IPv4Address)
		}
		if current != nil {
			// Claim before dispatch: a lost reply can leave the endpoint
			// detached even when Disconnect returns an error.
			*reconnectPending = true
			if _, err := docker.NetworkDisconnect(ctx, network, mobycl.NetworkDisconnectOptions{Container: id}); err != nil {
				return classifyDispatched(ctx, err)
			}
		}
		_, err := docker.NetworkConnect(ctx, network, mobycl.NetworkConnectOptions{Container: id, EndpointConfig: recorded.Copy()})
		if err == nil {
			*reconnectPending = false
		}
		return classifyDispatched(ctx, err)
	})
	if err != nil {
		return fmt.Errorf("keep MON address %s: %w", recorded.IPAMConfig.IPv4Address, err)
	}
	return nil
}

// monitorEndpoint inspects the container and passes whether it runs and its
// endpoint on network, nil when it is not attached, to use. It returns the
// endpoint.
func monitorEndpoint(ctx context.Context, id, network string, use func(networkLinkClient, bool, *dockernetwork.EndpointSettings) error) (*dockernetwork.EndpointSettings, error) {
	if id == "" {
		return nil, errors.New("MON container has no ID")
	}
	docker, err := newMonitorAddressDocker(ctx)
	if err != nil {
		return nil, classifyDocker(ctx, err)
	}
	inspection, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
	if err != nil {
		return nil, errors.Join(classifyDocker(ctx, err), classifyDocker(ctx, docker.Close()))
	}
	var endpoint *dockernetwork.EndpointSettings
	if inspection.Container.NetworkSettings != nil {
		endpoint = inspection.Container.NetworkSettings.Networks[network]
	}
	running := inspection.Container.State != nil && inspection.Container.State.Running
	return endpoint, errors.Join(use(docker, running, endpoint), classifyDocker(ctx, docker.Close()))
}

// Docker can recycle a stopped or detached MON's address. Reserve the
// complete endpoint whenever an address is absent from the live endpoints.
func (c *Container) joinBridgeEndpoint(ctx context.Context, status QuorumStatus) (testcontainers.ContainerCustomizer, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, classifyDocker(ctx, err)
	}
	defer func() { _ = docker.Close() }()
	name := c.nets.public.Name
	inspection, err := docker.NetworkInspect(ctx, name, mobycl.NetworkInspectOptions{})
	if err != nil {
		return nil, classifyDocker(ctx, err)
	}
	ipam, err := c.nets.monitorPins.monitorJoinIPAM(inspection.Network, status)
	if err != nil || ipam == nil {
		return nil, err
	}
	return testcontainers.WithEndpointSettingsModifier(func(settings map[string]*dockernetwork.EndpointSettings) {
		if settings[name] == nil {
			settings[name] = &dockernetwork.EndpointSettings{}
		}
		settings[name].IPAMConfig = ipam
	}), nil
}

func (pins monitorPins) monitorJoinIPAM(network dockernetwork.Inspect, status QuorumStatus) (*dockernetwork.EndpointIPAMConfig, error) {
	used := make(map[netip.Addr]bool)
	for _, endpoint := range network.Containers {
		used[endpoint.IPv4Address.Addr()] = true
		used[endpoint.IPv6Address.Addr()] = true
	}
	pin := false
	reserve := func(ip netip.Addr) {
		if ip.IsValid() && !used[ip] {
			used[ip] = true
			pin = true
		}
	}
	for _, member := range status.MonMap.Mons {
		if len(member.PublicAddrs.Addrvec) == 0 {
			return nil, fmt.Errorf("MON %s has no public address", member.Name)
		}
		for _, addr := range member.PublicAddrs.Addrvec {
			endpoint, _, _ := strings.Cut(addr.Addr, "/")
			ap, err := netip.ParseAddrPort(endpoint)
			if err != nil {
				return nil, err
			}
			reserve(ap.Addr().Unmap())
		}
		if slot := pins[member.Name]; slot != nil {
			if recorded := slot.Load(); recorded != nil {
				reserve(recorded.IPv4Address)
				reserve(recorded.IPv6Address)
			}
		}
	}
	if !pin {
		return nil, nil
	}
	// The restart hook compares both families of an explicit request.
	pin4, pin6 := false, false
	for _, cfg := range network.IPAM.Config {
		pin4 = pin4 || cfg.Subnet.Addr().Is4()
		pin6 = pin6 || cfg.Subnet.Addr().Is6()
	}
	if !pin4 && !pin6 {
		return nil, errors.New("no MON bridge subnet")
	}
	var ipam dockernetwork.EndpointIPAMConfig
	var err error
	if pin4 {
		ipam.IPv4Address, err = freeMonitorAddress(network, used, AddressIPv4)
		if err != nil {
			return nil, err
		}
	}
	if pin6 {
		ipam.IPv6Address, err = freeMonitorAddress(network, used, AddressIPv6)
		if err != nil {
			return nil, err
		}
	}
	return &ipam, nil
}

func freeMonitorAddress(network dockernetwork.Inspect, used map[netip.Addr]bool, family AddressFamily) (netip.Addr, error) {
	subnet, err := familySubnet(network.IPAM.Config, family)
	if err != nil {
		return netip.Addr{}, err
	}
	for _, config := range network.IPAM.Config {
		used[config.Gateway] = true
		for _, addr := range config.AuxAddress {
			used[addr] = true
		}
	}
	// Skip the network and broadcast addresses.
	for ip := subnet.Addr().Next(); subnet.Contains(ip.Next()); ip = ip.Next() {
		if !used[ip] {
			return ip, nil
		}
	}
	return netip.Addr{}, fmt.Errorf("no free MON address on %s", subnet)
}
