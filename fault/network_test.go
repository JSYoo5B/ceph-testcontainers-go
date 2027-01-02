package fault

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

type linkDockerFake struct {
	inspectIDs, connectTargets       []string
	endpoint                         *dockernetwork.EndpointSettings
	inspectErr, connectErr, closeErr error
	// disconnect runs inside NetworkDisconnect; nil means no apply test
	// uses the fake.
	disconnect                    func(ctx context.Context) error
	connects, closes, disconnects int
	applyOnError                  bool
	missingAfterConnect           bool
	stopped                       bool
}

func (d *linkDockerFake) ContainerInspect(_ context.Context, id string, _ mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error) {
	d.inspectIDs = append(d.inspectIDs, id)
	if d.inspectErr != nil {
		return mobycl.ContainerInspectResult{}, d.inspectErr
	}
	networks := map[string]*dockernetwork.EndpointSettings{}
	if d.endpoint != nil {
		networks["cluster-network"] = d.endpoint
	}
	return mobycl.ContainerInspectResult{Container: container.InspectResponse{State: &container.State{Running: !d.stopped}, NetworkSettings: &container.NetworkSettings{Networks: networks}}}, nil
}

func (d *linkDockerFake) NetworkDisconnect(ctx context.Context, _ string, _ mobycl.NetworkDisconnectOptions) (mobycl.NetworkDisconnectResult, error) {
	if d.disconnect == nil {
		panic("not used by restoration tests")
	}
	d.disconnects++
	return mobycl.NetworkDisconnectResult{}, d.disconnect(ctx)
}

func (d *linkDockerFake) NetworkConnect(_ context.Context, network string, opts mobycl.NetworkConnectOptions) (mobycl.NetworkConnectResult, error) {
	d.connects++
	d.connectTargets = append(d.connectTargets, network+"/"+opts.Container)
	if d.missingAfterConnect {
		d.inspectErr = errdefs.ErrNotFound
	}
	if d.connectErr == nil || d.applyOnError {
		d.endpoint = opts.EndpointConfig.Copy()
		d.endpoint.IPAddress = opts.EndpointConfig.IPAMConfig.IPv4Address
		d.endpoint.GlobalIPv6Address = opts.EndpointConfig.IPAMConfig.IPv6Address
	}
	return mobycl.NetworkConnectResult{}, d.connectErr
}

func (d *linkDockerFake) Close() error { d.closes++; return d.closeErr }

func newLinkFake() (*NetworkInterruption, *linkDockerFake) {
	ip := netip.MustParseAddr("172.22.0.8")
	original := &dockernetwork.EndpointSettings{IPAddress: ip, Aliases: []string{"osd-0"}, NetworkID: "old-network-id", EndpointID: "old-endpoint-id", Gateway: netip.MustParseAddr("172.22.0.1"), GwPriority: 5}
	d := &linkDockerFake{}
	return newNetworkInterruption(d, "osd-0", "cluster-network", original), d
}

// newDualStackLinkFake is newLinkFake for an endpoint of a dual-stack bridge.
func newDualStackLinkFake() (*NetworkInterruption, *linkDockerFake) {
	ip := netip.MustParseAddr("172.22.0.8")
	original := &dockernetwork.EndpointSettings{IPAddress: ip, GlobalIPv6Address: netip.MustParseAddr("fd62:93fe:2c9e::8"), Aliases: []string{"osd-0"}, GwPriority: 5}
	d := &linkDockerFake{}
	return newNetworkInterruption(d, "osd-0", "cluster-network", original), d
}

func TestInterruptedDualStackEndpointRestoresBothAddresses(t *testing.T) {
	link, d := newDualStackLinkFake()
	if err := link.Restore(t.Context()); err != nil || !link.complete {
		t.Fatal(err)
	}
	if d.endpoint.IPAddress != link.OriginalAddress || d.endpoint.GlobalIPv6Address != netip.MustParseAddr("fd62:93fe:2c9e::8") {
		t.Fatalf("restored endpoint lost an advertised address: %+v", d.endpoint)
	}
}

// An external reattachment with the original IPv4 address, aliases and
// gateway priority but another or no IPv6 address is refused, and the handle
// can restore once the endpoint is back at its original addresses.
func TestInterruptedDualStackEndpointRefusesChangedIPv6(t *testing.T) {
	link, d := newDualStackLinkFake()
	for _, ipv6 := range []netip.Addr{netip.MustParseAddr("fd62:93fe:2c9e::9"), {}} {
		d.endpoint = &dockernetwork.EndpointSettings{IPAddress: link.OriginalAddress, GlobalIPv6Address: ipv6, Aliases: []string{"osd-0"}, GwPriority: 5}
		if err := link.Restore(t.Context()); err == nil || link.complete || d.connects != 0 || d.closes != 0 || d.endpoint.GlobalIPv6Address != ipv6 {
			t.Fatalf("accepted or overwrote an endpoint with IPv6 %v: %v", ipv6, err)
		}
	}
	d.endpoint.GlobalIPv6Address = netip.MustParseAddr("fd62:93fe:2c9e::8")
	if err := link.Restore(t.Context()); err != nil || !link.complete || d.connects != 0 || d.closes != 1 {
		t.Fatalf("restoring the original addresses failed: %v", err)
	}
}

func TestInterruptedEndpointRestoresAdvertisedIdentity(t *testing.T) {
	link, d := newLinkFake()
	if err := link.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if d.endpoint.IPAddress != link.OriginalAddress || d.endpoint.Aliases[0] != "osd-0" || d.endpoint.GwPriority != 5 || d.endpoint.NetworkID != "" || d.endpoint.EndpointID != "" || d.endpoint.Gateway.IsValid() {
		t.Fatalf("restoration changed advertised address/aliases or reused operational state: %+v", d.endpoint)
	}
	if err := link.Restore(t.Context()); err != nil || d.connects != 1 || d.closes != 1 {
		t.Fatal("completed endpoint restoration was repeated")
	}
}

func TestInterruptedEndpointReconcilesUncertainReconnectAndClose(t *testing.T) {
	link, d := newLinkFake()
	d.connectErr, d.applyOnError = errors.New("transport lost response"), true
	if err := link.Restore(t.Context()); err == nil || d.closes != 0 {
		t.Fatal("uncertain reconnect lost retryable ownership")
	}
	d.connectErr, d.closeErr = nil, errors.New("close failed")
	if err := link.Restore(t.Context()); err == nil || d.connects != 1 {
		t.Fatal("retry reconnected the already restored endpoint")
	}
	d.closeErr = nil
	if err := link.Restore(t.Context()); err != nil || !link.complete || d.connects != 1 || d.closes != 2 {
		t.Fatalf("close retry: %v", err)
	}
}

func TestInterruptedEndpointPreservesExternalReplacementAndMissingContainer(t *testing.T) {
	link, d := newLinkFake()
	d.endpoint = &dockernetwork.EndpointSettings{IPAddress: netip.MustParseAddr("172.22.0.9")}
	if err := link.Restore(t.Context()); err == nil || d.connects != 0 || d.closes != 0 {
		t.Fatal("overwrote an externally replaced endpoint")
	}
	d.inspectErr = errdefs.ErrNotFound
	if err := link.Restore(t.Context()); err != nil || !link.complete || d.connects != 0 || d.closes != 1 {
		t.Fatalf("removed container cleanup: %v", err)
	}
}

func TestInterruptedEndpointDoesNotMistakeMissingNetworkForRemovedContainer(t *testing.T) {
	link, d := newLinkFake()
	d.connectErr = errdefs.ErrNotFound
	if err := link.Restore(t.Context()); err == nil || link.complete || d.closes != 0 {
		t.Fatal("missing network discarded restoration of a live caller container")
	}
	d.missingAfterConnect = true
	if err := link.Restore(t.Context()); err != nil || !link.complete || d.closes != 1 {
		t.Fatalf("container removed during reconnect could not be cleaned up: %v", err)
	}
}

func TestInterruptedEndpointRequiresOriginalPeerAliases(t *testing.T) {
	link, d := newLinkFake()
	d.endpoint = &dockernetwork.EndpointSettings{IPAddress: link.OriginalAddress, GwPriority: 5}
	if err := link.Restore(t.Context()); err == nil || link.complete || d.closes != 0 {
		t.Fatal("accepted a reattached IP without the original peer DNS identity")
	}
}

func TestClusterCleanupRetainsNetworkAfterCallerRestoreFailure(t *testing.T) {
	link, d := newLinkFake()
	d.connectErr = errors.New("temporary reconnect failure")
	cluster := testhelper.TestCluster(nil, testhelper.TestConfig{NetworkName: link.NetworkName})
	trackInterruption(cluster, "client", link)
	if err := cluster.Terminate(t.Context()); err == nil || testhelper.TestNetworkRemoved(cluster) || link.complete || d.closes != 0 {
		t.Fatal("cleanup removed the original network needed to restore a caller-owned client")
	}
}

func TestInterruptNetworkClassifiesRefusalsBeforeDocker(t *testing.T) {
	target := pauseTestContainer{id: "osd-0"}
	_, terminated := faulthook.Terminated()
	for name, refusal := range map[string]struct {
		config testhelper.TestConfig
		ctr    testcontainers.Container
		plane  ceph.NetworkPlane
	}{
		"host network":  {testhelper.TestConfig{HostNetwork: true, NetworkName: "ceph-public"}, target, ceph.PublicNetworkPlane},
		"nil container": {testhelper.TestConfig{NetworkName: "ceph-public"}, nil, ceph.PublicNetworkPlane},
		"unstarted":     {testhelper.TestConfig{NetworkName: "ceph-public"}, pauseTestContainer{}, ceph.PublicNetworkPlane},
		"invalid plane": {testhelper.TestConfig{NetworkName: "ceph-public"}, target, ceph.NetworkPlane("storage")},
		"no bridge yet": {testhelper.TestConfig{}, target, ceph.PublicNetworkPlane},
		"terminated":    {testhelper.TestConfig{Closed: true, NetworkName: "ceph-public"}, target, ceph.PublicNetworkPlane},
	} {
		link, err := InterruptNetwork(t.Context(), testhelper.TestCluster(nil, refusal.config), refusal.ctr, refusal.plane)
		if !errors.Is(err, ceph.ErrInvalidRequest) || link != nil {
			t.Fatalf("%s: refusal is not ceph.ErrInvalidRequest: %v", name, err)
		}
		if refusal.config.Closed && !errors.Is(err, terminated) {
			t.Fatalf("%s: refusal is not the terminated cluster error: %v", name, err)
		}
	}
	for _, name := range []string{"", "host", "none", "bridge"} {
		if link, err := InterruptLink(t.Context(), target, name); !errors.Is(err, ceph.ErrInvalidRequest) || link != nil {
			t.Fatalf("InterruptLink(%q) refusal is not ceph.ErrInvalidRequest: %v", name, err)
		}
	}
}

// InterruptNetwork and ApplyNetworkProfile select their bridge here. A profile
// with an unknown plane is refused earlier, with its other fields.
func TestPlaneBridge(t *testing.T) {
	facts := ceph.ClusterFacts{NetworkName: "tc-public", ClusterNetworkName: "tc-cluster"}
	for plane, want := range map[ceph.NetworkPlane]string{ceph.PublicNetworkPlane: "tc-public", ceph.ClusterNetworkPlane: "tc-cluster"} {
		if name, err := planeBridge(facts, plane); err != nil || name != want {
			t.Errorf("plane %q is on %q, want %q: %v", plane, name, want, err)
		}
	}
	for _, plane := range []ceph.NetworkPlane{"", "storage"} {
		if name, err := planeBridge(facts, plane); !errors.Is(err, ceph.ErrInvalidRequest) || name != "" {
			t.Errorf("unknown plane %q is on %q: %v", plane, name, err)
		}
	}
	if name, err := planeBridge(ceph.ClusterFacts{}, ceph.PublicNetworkPlane); !errors.Is(err, ceph.ErrInvalidRequest) || name != "" {
		t.Errorf("a missing bridge is %q: %v", name, err)
	}
}

func TestInterruptedEndpointRestoresOriginalTarget(t *testing.T) {
	for _, tc := range []struct {
		name             string
		managed, missing bool
	}{
		{name: "explicit restore"},
		{name: "cluster cleanup", managed: true},
		{name: "original container removed", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			link, d := newLinkFake()
			restore := link.Restore
			if tc.managed {
				cluster := testhelper.TestCluster(nil, testhelper.TestConfig{})
				trackInterruption(cluster, link.ContainerID, link)
				restore = func(ctx context.Context) error { return cluster.Terminate(ctx) }
			}
			originalAddress := link.OriginalAddress
			link.ContainerID, link.NetworkName, link.OriginalAddress = "unrelated", "foreign-network", netip.MustParseAddr("192.0.2.5")
			var wantConnect []string
			if tc.missing {
				d.inspectErr = errdefs.ErrNotFound
			} else {
				wantConnect = []string{"cluster-network/osd-0"}
			}
			if err := restore(t.Context()); err != nil || !link.complete ||
				!slices.Equal(d.inspectIDs, []string{"osd-0"}) || !slices.Equal(d.connectTargets, wantConnect) {
				t.Fatalf("inspect=%v connect=%v err=%v", d.inspectIDs, d.connectTargets, err)
			}
			if !tc.missing && d.endpoint.IPAddress != originalAddress {
				t.Fatalf("restoration used the edited address: %v", d.endpoint.IPAddress)
			}
		})
	}
}

func TestStoppedRestoreAfterLostConnectReply(t *testing.T) {
	for name, enrollment := range map[string]func(context.Context, bool) error{
		"ordinary container": nil,
		"enrolled peer":      func(context.Context, bool) error { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			link, d := newDualStackLinkFake()
			link.enrollment = enrollment
			d.stopped = true
			// Docker kept the requested endpoint without assigning live addresses.
			d.endpoint = link.endpoint.Copy()
			original := d.endpoint.IPAMConfig.IPv4Address
			d.endpoint.IPAMConfig.IPv4Address = netip.MustParseAddr("172.22.0.9")
			if err := link.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || link.complete || d.connects != 0 {
				t.Fatalf("foreign configured address was not refused: %v", err)
			}
			d.endpoint.IPAMConfig.IPv4Address = original
			d.stopped = false
			if err := link.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || link.complete || d.connects != 0 {
				t.Fatalf("running container without live addresses was not refused: %v", err)
			}
			d.stopped = true
			if err := link.Restore(t.Context()); err != nil || !link.complete || d.connects != 0 || d.closes != 1 {
				t.Fatalf("restore stopped endpoint: %v connects=%d closes=%d", err, d.connects, d.closes)
			}
		})
	}
}
