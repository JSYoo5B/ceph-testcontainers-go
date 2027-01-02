package ceph

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// monitorEndpointModel is one MON container on the public bridge as Docker
// keeps it: whether it runs, and its endpoint, nil while detached. Like
// Docker, it assigns the address when the container starts: the requested
// one, or the lowest free one for a dynamic endpoint.
type monitorEndpointModel struct {
	running                             bool
	endpoint                            *dockernetwork.EndpointSettings
	taken                               map[netip.Addr]bool
	connects                            int
	disconnects                         int
	disconnectError, connectError       error
	disconnectNoEffect, connectNoEffect bool
}

func (m *monitorEndpointModel) ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error) {
	networks := map[string]*dockernetwork.EndpointSettings{}
	if m.endpoint != nil {
		networks["public"] = m.endpoint.Copy()
	}
	return mobycl.ContainerInspectResult{Container: container.InspectResponse{
		State: &container.State{Running: m.running}, NetworkSettings: &container.NetworkSettings{Networks: networks},
	}}, nil
}

func (m *monitorEndpointModel) NetworkDisconnect(context.Context, string, mobycl.NetworkDisconnectOptions) (mobycl.NetworkDisconnectResult, error) {
	m.disconnects++
	if !m.disconnectNoEffect {
		m.endpoint = nil
	}
	return mobycl.NetworkDisconnectResult{}, m.disconnectError
}

func (m *monitorEndpointModel) NetworkConnect(_ context.Context, _ string, opts mobycl.NetworkConnectOptions) (mobycl.NetworkConnectResult, error) {
	m.connects++
	if !m.connectNoEffect {
		m.endpoint = opts.EndpointConfig.Copy()
	}
	return mobycl.NetworkConnectResult{}, m.connectError
}

func (m *monitorEndpointModel) Close() error { return nil }

// start runs the container: the endpoint gets its requested address, or the
// lowest one that no other container holds.
func (m *monitorEndpointModel) start() {
	m.running = true
	if m.endpoint == nil {
		return
	}
	if m.endpoint.IPAMConfig != nil && m.endpoint.IPAMConfig.IPv4Address.IsValid() {
		m.endpoint.IPAddress = m.endpoint.IPAMConfig.IPv4Address
		return
	}
	for address := netip.MustParseAddr("172.19.0.2"); ; address = address.Next() {
		if !m.taken[address] {
			m.endpoint.IPAddress = address
			return
		}
	}
}

func (m *monitorEndpointModel) stop() {
	m.running = false
	if m.endpoint != nil {
		m.endpoint.IPAddress = netip.Addr{}
	}
}

type monitorAddressContainer struct{ testcontainers.Container }

func (monitorAddressContainer) GetContainerID() string { return "mon-a" }

// monitorAddressHooks returns the record and pin hooks of one MON container,
// with Docker replaced by model.
func monitorAddressHooks(t *testing.T, model *monitorEndpointModel) (record, pin func() error) {
	t.Helper()
	previous := newMonitorAddressDocker
	newMonitorAddressDocker = func(context.Context) (networkLinkClient, error) { return model, nil }
	t.Cleanup(func() { newMonitorAddressDocker = previous })
	var req testcontainers.GenericContainerRequest
	if err := new(networkState).keepMonitorAddress("public", "a").Customize(&req); err != nil {
		t.Fatal(err)
	}
	hooks := req.LifecycleHooks[len(req.LifecycleHooks)-1]
	ctr := monitorAddressContainer{}
	return func() error { return hooks.PostReadies[0](t.Context(), ctr) },
		func() error { return hooks.PreStarts[0](t.Context(), ctr) }
}

// startedMonitor is a MON that started once at 172.19.0.2 with a dynamic
// endpoint, and whose hooks recorded it.
func startedMonitor(t *testing.T) (*monitorEndpointModel, func() error) {
	t.Helper()
	model := &monitorEndpointModel{taken: map[netip.Addr]bool{}, endpoint: &dockernetwork.EndpointSettings{Aliases: []string{"ceph-mon"}}}
	record, pin := monitorAddressHooks(t, model)
	model.start()
	if err := record(); err != nil {
		t.Fatal(err)
	}
	return model, pin
}

func TestMonitorAddressSurvivesARestartAfterAnotherContainerTookIt(t *testing.T) {
	model, pin := startedMonitor(t)
	model.stop()
	if err := pin(); err != nil {
		t.Fatal(err)
	}
	// Another container starts first and takes the lowest free address,
	// 172.19.0.2 for a dynamic endpoint; the pinned MON still gets it back.
	model.taken[netip.MustParseAddr("172.19.0.2")] = true
	model.start()
	if model.endpoint == nil || model.endpoint.IPAddress != netip.MustParseAddr("172.19.0.2") ||
		model.endpoint.IPAMConfig == nil || model.endpoint.IPAMConfig.IPv4Address != netip.MustParseAddr("172.19.0.2") ||
		len(model.endpoint.Aliases) != 1 || model.endpoint.Aliases[0] != "ceph-mon" {
		t.Fatalf("the MON did not get its recorded address back: %+v", model.endpoint)
	}
	// Once pinned, later starts leave the endpoint alone.
	model.stop()
	connects := model.connects
	if err := pin(); err != nil || model.connects != connects {
		t.Fatalf("a pinned endpoint was reconnected: %v, %d connects", err, model.connects)
	}
}

func TestMonitorAddressKeepsANetworkInterruptionUntilItsOwnerRestores(t *testing.T) {
	model, pin := startedMonitor(t)
	// InterruptNetwork detached the endpoint, then the MON stopped.
	model.endpoint = nil
	model.stop()
	err := pin()
	if !errors.Is(err, ErrInvalidRequest) || model.endpoint != nil || model.connects != 0 || model.disconnects != 0 {
		t.Fatalf("Start reattached an interrupted MON: %v, endpoint %+v, %d connects", err, model.endpoint, model.connects)
	}
	// Restore reattaches the original address explicitly; the MON then starts
	// there without another reconnect.
	model.endpoint = dockerbridge.RestoreEndpoint(&dockernetwork.EndpointSettings{IPAddress: netip.MustParseAddr("172.19.0.2"), Aliases: []string{"ceph-mon"}})
	if err := pin(); err != nil || model.connects != 0 {
		t.Fatalf("a restored endpoint: %v, %d connects", err, model.connects)
	}
	model.start()
	if model.endpoint.IPAddress != netip.MustParseAddr("172.19.0.2") {
		t.Fatalf("the restored MON started at %s", model.endpoint.IPAddress)
	}
}

func TestMonitorAddressRefusesAnEndpointPinnedElsewhere(t *testing.T) {
	model, pin := startedMonitor(t)
	model.stop()
	model.endpoint.IPAMConfig = &dockernetwork.EndpointIPAMConfig{IPv4Address: netip.MustParseAddr("172.19.0.9")}
	if err := pin(); err == nil || model.connects != 0 || model.disconnects != 0 || model.endpoint.IPAMConfig.IPv4Address != netip.MustParseAddr("172.19.0.9") {
		t.Fatalf("an endpoint pinned elsewhere was replaced: %v, %+v", err, model.endpoint)
	}
}

func TestMonitorAddressLeavesARunningMonitorAlone(t *testing.T) {
	model, pin := startedMonitor(t)
	if err := pin(); err != nil || model.connects != 0 || model.disconnects != 0 {
		t.Fatalf("Start on a running MON touched its endpoint: %v, %d connects, %d disconnects", err, model.connects, model.disconnects)
	}
}

func TestMonitorAddressRetriesItsOwnUncertainReconnect(t *testing.T) {
	for _, step := range []string{"disconnect", "connect"} {
		for _, applied := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/applied=%t", step, applied), func(t *testing.T) {
				model, pin := startedMonitor(t)
				model.stop()
				injected := errors.New("Docker reply unavailable")
				if step == "disconnect" {
					model.disconnectError, model.disconnectNoEffect = injected, !applied
				} else {
					model.connectError, model.connectNoEffect = injected, !applied
				}
				if err := pin(); !errors.Is(err, injected) {
					t.Fatalf("lost operation error: %v", err)
				}
				wantDetached := step == "connect" && !applied || step == "disconnect" && applied
				if (model.endpoint == nil) != wantDetached {
					t.Fatalf("unexpected endpoint after failed dispatch: %+v", model.endpoint)
				}
				model.disconnectError, model.connectError = nil, nil
				model.disconnectNoEffect, model.connectNoEffect = false, false
				if err := pin(); err != nil {
					t.Fatalf("fresh Start could not recover: %v", err)
				}
				model.start()
				if model.endpoint.IPAddress != netip.MustParseAddr("172.19.0.2") {
					t.Fatalf("MON address changed: %+v", model.endpoint)
				}
				model.stop()
				model.endpoint = nil
				if err := pin(); !errors.Is(err, ErrInvalidRequest) {
					t.Fatalf("completed recovery retained authority to attach: %v", err)
				}
			})
		}
	}
}

func TestMonitorAddressForeignReconnectEndsRecoveryAuthority(t *testing.T) {
	model, pin := startedMonitor(t)
	model.stop()
	model.connectError, model.connectNoEffect = errors.New("connect failed"), true
	if err := pin(); err == nil {
		t.Fatal("failed connect accepted")
	}
	model.endpoint = &dockernetwork.EndpointSettings{IPAMConfig: &dockernetwork.EndpointIPAMConfig{IPv4Address: netip.MustParseAddr("172.19.0.9")}}
	model.connectError, model.connectNoEffect = nil, false
	if err := pin(); err == nil {
		t.Fatal("foreign explicit endpoint accepted")
	}
	model.endpoint = nil
	if err := pin(); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("foreign endpoint detachment inherited recovery authority: %v", err)
	}
}

func TestMonitorJoinExcludesStoppedDetachedAndAllocatedAddresses(t *testing.T) {
	var network dockernetwork.Inspect
	network.IPAM.Config = []dockernetwork.IPAMConfig{{
		Subnet:     netip.MustParsePrefix("192.0.2.0/29"),
		Gateway:    netip.MustParseAddr("192.0.2.1"),
		AuxAddress: map[string]netip.Addr{"reserved": netip.MustParseAddr("192.0.2.4")},
	}}
	network.Containers = map[string]dockernetwork.EndpointResource{
		"live": {IPv4Address: netip.MustParsePrefix("192.0.2.3/29")},
	}
	var status QuorumStatus
	for _, ip := range []string{"192.0.2.2", "192.0.2.5"} {
		m := quorumMember{Name: ip}
		m.PublicAddrs.Addrvec = append(m.PublicAddrs.Addrvec, struct {
			Type string `json:"type"`
			Addr string `json:"addr"`
		}{"v2", ip + ":3300/0"})
		status.MonMap.Mons = append(status.MonMap.Mons, m)
	}
	if ipam, err := monitorPins(nil).monitorJoinIPAM(network, status); err != nil || ipam == nil || ipam.IPv4Address.String() != "192.0.2.6" {
		t.Fatalf("free address = %v, %v", ipam, err)
	}
	network.Containers["other"] = dockernetwork.EndpointResource{IPv4Address: netip.MustParsePrefix("192.0.2.6/29")}
	if ipam, err := monitorPins(nil).monitorJoinIPAM(network, status); err == nil {
		t.Fatalf("selected %v on a full bridge", ipam)
	}
}

func TestMonitorJoinReservesUnadvertisedRestartAddress(t *testing.T) {
	var network dockernetwork.Inspect
	network.IPAM.Config = []dockernetwork.IPAMConfig{
		{Subnet: netip.MustParsePrefix("192.0.2.0/24"), Gateway: netip.MustParseAddr("192.0.2.1")},
		{Subnet: netip.MustParsePrefix("2001:db8::/64"), Gateway: netip.MustParseAddr("2001:db8::1")},
	}
	pins := monitorPins{"b": new(atomic.Pointer[dockernetwork.EndpointIPAMConfig])}
	pins["b"].Store(&dockernetwork.EndpointIPAMConfig{IPv4Address: netip.MustParseAddr("192.0.2.2"), IPv6Address: netip.MustParseAddr("2001:db8::2")})
	var status QuorumStatus
	m := quorumMember{Name: "b"}
	m.PublicAddrs.Addrvec = append(m.PublicAddrs.Addrvec, struct {
		Type string `json:"type"`
		Addr string `json:"addr"`
	}{"v2", "[2001:db8::2]:3300/0"})
	status.MonMap.Mons = append(status.MonMap.Mons, m)
	ipam, err := pins.monitorJoinIPAM(network, status)
	if err != nil || ipam == nil || ipam.IPv4Address.String() != "192.0.2.3" || ipam.IPv6Address.String() != "2001:db8::3" {
		t.Fatalf("dual-stack request: %+v %v", ipam, err)
	}
}
