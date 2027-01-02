package multisite

import (
	"errors"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// The fixture selects the zone link's network and peer itself: a request
// that names its own, a zone's link to itself, or unknown zones are refused
// before anything runs.
func TestZoneLinkProfileRefusesBeforeAnythingRuns(t *testing.T) {
	probe := &clustertest.NativeCallCounter{}
	f := &Fixture{realm: rgwRealmAccess{sourceClient: probe, destinationClient: probe, config: realmSpec{SourceZone: "a", DestinationZone: "b"}}}
	loss := fault.NetworkProfile{HelperImage: "netem-helper:test", Loss: 100}
	for name, edit := range map[string]func(*fault.NetworkProfile){
		"a plane":           func(d *fault.NetworkProfile) { d.Plane = ceph.PublicNetworkPlane },
		"a peer":            func(d *fault.NetworkProfile) { d.Peer = netip.MustParseAddr("10.88.0.7") },
		"a port":            func(d *fault.NetworkProfile) { d.PeerPort = 7480 },
		"peers":             func(d *fault.NetworkProfile) { d.Peers = []fault.NetworkPeer{} },
		"inbound":           func(d *fault.NetworkProfile) { d.Direction = fault.Inbound },
		"both directions":   func(d *fault.NetworkProfile) { d.Direction = fault.BothDirections },
		"unknown direction": func(d *fault.NetworkProfile) { d.Direction = fault.NetworkDirection(20) },
	} {
		profile := loss
		edit(&profile)
		if lease, err := f.ApplyZoneLinkProfile(t.Context(), "b", "a", profile); !errors.Is(err, ceph.ErrInvalidRequest) || lease != nil {
			t.Errorf("%s: %v, %v", name, lease, err)
		}
	}
	if _, err := f.ApplyZoneLinkProfile(t.Context(), "a", "a", loss); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("a link to itself: %v", err)
	}
	// Without the multisite bridge there is no link to shape.
	if _, err := f.ApplyZoneLinkProfile(t.Context(), "b", "a", loss); err == nil {
		t.Error("a fixture without a bridge accepted a zone link profile")
	}
	f.httpNetwork = &testcontainers.DockerNetwork{Name: "bridge"}
	f.Source = &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}
	for name, zones := range map[string][2]string{
		"an unknown zone": {"z", "a"}, "an unknown peer": {"a", "z"},
		// Zone b has no gateway yet.
		"a zone without a gateway": {"b", "a"}, "a peer without a gateway": {"a", "b"},
	} {
		if lease, err := f.ApplyZoneLinkProfile(t.Context(), zones[0], zones[1], loss); !errors.Is(err, ceph.ErrInvalidRequest) || lease != nil {
			t.Errorf("%s: %v, %v", name, lease, err)
		}
	}
	if probe.Execs.Load() != 0 {
		t.Fatal("a refused zone link profile ran a native command")
	}
}
