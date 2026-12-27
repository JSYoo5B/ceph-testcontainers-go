package ceph

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

// generationDouble is a created MON container: only its ID is read.
type generationDouble struct {
	testcontainers.Container
	id string
}

func (d generationDouble) GetContainerID() string { return d.id }

// noRecipe is a MON recipe with no options.
func noRecipe([]int) []testcontainers.ContainerCustomizer { return nil }

func TestMonitorStorageVolumeNeedsIPv4AndOneCarrier(t *testing.T) {
	volume := WithMonitorStorage(MonitorStorage{}.WithVolume())
	settings, err := resolveOptions("example.invalid/ceph:x", []testcontainers.ContainerCustomizer{volume})
	if err != nil || !settings.monitorVolume {
		t.Fatalf("bridge IPv4 volume: %v %v", settings.monitorVolume, err)
	}
	if settings, err := resolveOptions("example.invalid/ceph:x", []testcontainers.ContainerCustomizer{volume, WithHostNetwork()}); err != nil || !settings.monitorVolume {
		t.Fatalf("host network volume: %v %v", settings.monitorVolume, err)
	}
	if settings, err := resolveOptions("example.invalid/ceph:x", []testcontainers.ContainerCustomizer{WithMonitorStorage(MonitorStorage{})}); err != nil || settings.monitorVolume {
		t.Fatalf("the zero value changed the settings: %v %v", settings.monitorVolume, err)
	}
	for name, opts := range map[string][]testcontainers.ContainerCustomizer{
		"twice":      {volume, volume},
		"IPv6":       {volume, WithNetworkConfig(NetworkConfig{}.WithAddressFamily(AddressIPv6))},
		"dual stack": {volume, WithNetworkConfig(NetworkConfig{}.WithAddressFamily(AddressDualStack))},
	} {
		if _, err := resolveOptions("example.invalid/ceph:x", opts); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// generationRequest applies what Create passes to the runner to a request.
func generationRequest(t *testing.T, launch monstore.Launch) (testcontainers.GenericContainerRequest, error) {
	t.Helper()
	c := &Container{}
	c.nets.public = &testcontainers.DockerNetwork{Name: "tc-public"}
	var req testcontainers.GenericContainerRequest
	c.daemonRunner = func(_ context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		req.Image = image
		for _, opt := range opts {
			if err := opt.Customize(&req); err != nil {
				return nil, err
			}
		}
		return generationDouble{id: "gen-1"}, nil
	}
	gens := c.monitorGenerations("b", noRecipe, []string{"true"})
	_, err := gens.Create(t.Context(), launch, "example.invalid/ceph:new")
	return req, err
}

func TestMonitorGenerationCreatesOnTheStoreVolumeWithoutStarting(t *testing.T) {
	first, err := generationRequest(t, monstore.Launch{Volume: "tc-ceph-mon-volume-1", Mode: monstore.Format, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	host := first.HostConfigModifier
	if host == nil || first.Started || first.Image != "example.invalid/ceph:new" {
		t.Fatalf("first generation request: started=%t image=%q", first.Started, first.Image)
	}
	hc := &container.HostConfig{}
	host(hc)
	if len(hc.Mounts) != 1 || hc.Mounts[0].Type != mount.TypeVolume || hc.Mounts[0].Source != "tc-ceph-mon-volume-1" ||
		hc.Mounts[0].Target != "/var/lib/ceph/mon/ceph-b" || hc.Mounts[0].VolumeOptions == nil || !hc.Mounts[0].VolumeOptions.NoCopy {
		t.Fatalf("store mount %+v", hc.Mounts)
	}
	if _, set := first.Env["CEPH_MON_STORE_MODE"]; set {
		t.Fatal("a first generation must be allowed to format")
	}
	endpoint := &monstore.Endpoint{IP: "172.30.0.5", Network: "tc-public"}
	later, err := generationRequest(t, monstore.Launch{Volume: "tc-ceph-mon-volume-1", Mode: monstore.Require, Generation: 2, Endpoint: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	if later.Env["CEPH_MON_STORE_MODE"] != "require" {
		t.Fatalf("a later generation must require the store: %v", later.Env)
	}
	settings := map[string]*dockernetwork.EndpointSettings{}
	if later.EndpointSettingsModifier == nil {
		t.Fatal("a later generation has no address request")
	}
	later.EndpointSettingsModifier(settings)
	if settings["tc-public"] == nil || settings["tc-public"].IPAMConfig == nil || settings["tc-public"].IPAMConfig.IPv4Address.String() != "172.30.0.5" {
		t.Fatalf("address request %+v", settings["tc-public"])
	}
	for name, e := range map[string]*monstore.Endpoint{
		"IPv6":          {IP: "fd00::5", Network: "tc-public"},
		"other network": {IP: "172.30.0.5", Network: "elsewhere"},
		"host ports":    {IP: "127.0.0.1", Ports: []int{3300}},
	} {
		if _, err := generationRequest(t, monstore.Launch{Volume: "v", Mode: monstore.Require, Generation: 2, Endpoint: e}); err == nil {
			t.Errorf("%s: an address the bridge cannot give was requested", name)
		}
	}
}

func TestMonitorGenerationClearsBeforeCreating(t *testing.T) {
	c := &Container{}
	c.nets.public = &testcontainers.DockerNetwork{Name: "tc-public"}
	created := 0
	c.daemonRunner = func(context.Context, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		created++
		return generationDouble{id: "gen-1"}, nil
	}
	gens := c.monitorGenerations("b", noRecipe, []string{"true"})
	gens.beforeCreate = func(context.Context) error { return errors.New("socket busy") }
	if _, err := gens.Create(t.Context(), monstore.Launch{Volume: "v", Mode: monstore.Format, Generation: 1}, "img"); err == nil || created != 0 {
		t.Fatalf("a failed preparation still created a container: %v %d", err, created)
	}
}

// Only a failure after the pre-create hooks, which testcontainers runs right
// before the create request, can leave a container behind.
func TestMonitorGenerationTellsAFailureBeforeTheCreateRequest(t *testing.T) {
	failure := errors.New("synthetic failure")
	runHooks := func(req testcontainers.GenericContainerRequest) {
		for _, hooks := range req.LifecycleHooks {
			for _, hook := range hooks.PreCreates {
				if err := hook(t.Context(), req.ContainerRequest); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for name, test := range map[string]struct {
		change    func(*monitorGenerations)
		requested bool
	}{
		"admin socket":   {change: func(g *monitorGenerations) { g.beforeCreate = func(context.Context) error { return failure } }},
		"image pull":     {},
		"create request": {requested: true},
		"port reservation": {change: func(g *monitorGenerations) {
			g.host = true
			g.reserve = func(context.Context, int, []int) (*hostPortLease, error) { return nil, failure }
		}},
	} {
		t.Run(name, func(t *testing.T) {
			c := &Container{}
			c.nets.public = &testcontainers.DockerNetwork{Name: "tc-public"}
			c.daemonRunner = func(_ context.Context, _ string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
				var req testcontainers.GenericContainerRequest
				for _, opt := range opts {
					if err := opt.Customize(&req); err != nil {
						return nil, err
					}
				}
				if test.requested {
					runHooks(req)
				}
				return nil, failure
			}
			gens := c.monitorGenerations("b", noRecipe, []string{"true"})
			if test.change != nil {
				test.change(gens)
			}
			id, err := gens.Create(t.Context(), monstore.Launch{Volume: "v", Mode: monstore.Format, Generation: 1}, "img")
			if id != "" || !errors.Is(err, failure) || monstore.IsNotRequested(err) == test.requested {
				t.Fatalf("create: %q %v, marked as not requested: %t", id, err, monstore.IsNotRequested(err))
			}
		})
	}
}

func TestReplaceMonitorRefusesBeforeTouchingAnything(t *testing.T) {
	c := &Container{}
	mon := &MonitorContainer{DaemonName: "b", owner: c}
	if _, err := mon.Replace(t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("without MON volume storage: %v", err)
	}
	c.settings.monitorVolume = true
	if _, err := mon.Replace(t.Context(), DaemonOptions{}.WithImage("")); err == nil {
		t.Fatal("an invalid image was accepted")
	}
	c.closed = true
	if _, err := mon.Replace(t.Context()); !errors.Is(err, errClusterTerminated) {
		t.Fatalf("closed cluster: %v", err)
	}
	c.closed = false
	if _, err := mon.Replace(t.Context()); err == nil {
		t.Fatal("a handle the cluster does not own was replaced")
	}
	if c.monStores.Store(mon.DaemonName) != nil {
		t.Fatal("a refused replacement published a store")
	}
	if _, err := (*MonitorContainer)(nil).Replace(t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("nil handle: %v", err)
	}
}

func TestMonitorReplacementPreservesUnconfirmedGenerationForRetry(t *testing.T) {
	failure := errors.New("removal confirmation failed")
	for _, name := range []string{"a", "b"} {
		t.Run(name, func(t *testing.T) {
			original := generationDouble{id: "original"}
			cluster := &Container{Container: generationDouble{id: "first"}}
			topology := cluster.monitorTopology()
			old := &MonitorContainer{Container: original, DaemonName: name, owner: cluster}
			if name == "a" {
				cluster.Container = original
				topology = cluster.monitorTopology()
			} else {
				topology.roster.addMonitor(name, old)
			}
			attachment := &monstore.Attachment{ID: "original", RemoveRequested: true}
			if next, err := topology.recordMonitorReplacement(old, attachment, nil, "image", failure); next != nil || !errors.Is(err, failure) {
				t.Fatalf("uncertain removal returned %v, %v", next, err)
			}
			if _, err := topology.currentMonitor(old); err != nil {
				t.Fatalf("original handle cannot retry: %v", err)
			}
			monitors, err := cluster.Monitors(t.Context())
			if err != nil || !slices.ContainsFunc(monitors, func(mon *MonitorContainer) bool {
				return mon.DaemonName == name && mon.Container == original
			}) {
				t.Fatalf("original monitor missing from roster after failed removal: %v, %v", monitors, err)
			}
			created := generationDouble{id: "replacement"}
			next, err := topology.recordMonitorReplacement(old, &monstore.Attachment{ID: "replacement"}, created, "image", nil)
			if err != nil || next == nil || next.Container != created || topology.roster.monitor(name) != next {
				t.Fatalf("retry returned %v, %v", next, err)
			}
			if _, err := topology.currentMonitor(old); err == nil {
				t.Fatal("confirmed replacement left the original handle current")
			}
		})
	}
}

func TestMonitorReplacementPreservesPreCreateFailureForRetry(t *testing.T) {
	failure := errors.New("endpoint hold failed")
	for _, name := range []string{"a", "b"} {
		t.Run(name, func(t *testing.T) {
			original := generationDouble{id: "original"}
			cluster := &Container{Container: generationDouble{id: "first"}}
			if name == "a" {
				cluster.Container = original
			}
			topology := cluster.monitorTopology()
			old := &MonitorContainer{Container: original, DaemonName: name, owner: cluster}
			if name != "a" {
				topology.roster.addMonitor(name, old)
			}
			next, err := topology.recordMonitorReplacement(old, nil, nil, "new-image", failure)
			if !errors.Is(err, failure) || next == nil || next.Container != nil || next.image != "new-image" || topology.roster.monitor(name) != next {
				t.Fatalf("pre-create failure lost retry handle: %+v %v", next, err)
			}
			if _, err := topology.currentMonitor(next); err != nil {
				t.Fatalf("retry handle was not current: %v", err)
			}
			if _, err := topology.currentMonitor(old); err == nil {
				t.Fatal("removed generation retained current ownership")
			}
			created := generationDouble{id: "replacement"}
			recovered, err := topology.recordMonitorReplacement(next, &monstore.Attachment{ID: "replacement"}, created, "new-image", nil)
			if err != nil || recovered == nil || recovered.Container != created || topology.roster.monitor(name) != recovered {
				t.Fatalf("retry did not publish replacement: %+v %v", recovered, err)
			}
		})
	}
}

func TestMonitorReplacementUnknownCreateDoesNotPublishRetryHandle(t *testing.T) {
	cluster := &Container{Container: generationDouble{id: "first"}}
	old := &MonitorContainer{Container: generationDouble{id: "original"}, DaemonName: "b", owner: cluster}
	topology := cluster.monitorTopology()
	topology.roster.addMonitor("b", old)
	if next, err := topology.recordMonitorReplacement(old, &monstore.Attachment{}, nil, "new-image", errors.New("creation reply lost")); next != nil || err == nil || topology.roster.monitor("b") != nil {
		t.Fatalf("unknown create outcome acquired a retry handle: %+v %v", next, err)
	}
}

func TestFirstMonitorRecipeEnrollsVolumeAndEphemeralGenerations(t *testing.T) {
	cluster := &Container{settings: options{zones: zoneSettings{names: []string{"a", "b"}, quorum: "a"}}, boundary: &zoneBoundary{}}
	cluster.nets.public = &testcontainers.DockerNetwork{Name: "test-public"}
	var req testcontainers.GenericContainerRequest
	for _, opt := range cluster.firstMonitorOptions("fsid", nil, nil) {
		if err := opt.Customize(&req); err != nil {
			t.Fatal(err)
		}
	}
	if req.Labels[zoneLabel] != "a" || req.Labels[zoneMemberLabel] != "mon.a" || len(req.LifecycleHooks) == 0 {
		t.Fatalf("missing MON a zone enrollment: labels %v, hooks %v", req.Labels, req.LifecycleHooks)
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
