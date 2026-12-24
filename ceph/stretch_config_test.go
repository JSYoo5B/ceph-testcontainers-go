package ceph

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func stretchTestLayout() (ZoneConfig, ClusterConfig) {
	return regionalZones().WithZones("a", "b", "c").WithQuorumZone("c").WithMonitorZones(DaemonZone{"a", "a"}, DaemonZone{"b", "b"}).WithStretchMode("c"),
		regionalLayout("a", "a", "b", "b").WithMonitorCount(3)
}

func TestStretchPreflight(t *testing.T) {
	z, c := stretchTestLayout()
	resolve := func(z ZoneConfig, c ClusterConfig, more ...testcontainers.ContainerCustomizer) (options, error) {
		return resolveOptions("img", append([]testcontainers.ContainerCustomizer{WithZoneConfig(z), WithClusterConfig(c)}, more...))
	}
	weights := func(x, y int) ClusterConfig {
		return regionalLayout(append(slices.Repeat([]string{"a"}, x), slices.Repeat([]string{"b"}, y)...)...).WithMonitorCount(3)
	}
	if _, err := resolve(z, weights(10, 11)); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		zones  ZoneConfig
		layout ClusterConfig
	}{
		"no zones":             {ZoneConfig{}.WithStretchMode("c"), c},
		"four zones":           {z.WithZones("a", "b", "c", "d"), c},
		"missing tie":          {z.WithStretchMode("d"), c},
		"empty tie":            {z.WithStretchMode(""), c},
		"extra tie monitor":    {z, c.WithMonitorCount(4)},
		"missing data monitor": {z.WithMonitorZones(DaemonZone{"a", "a"}, DaemonZone{"b", "a"}), c},
		"data tie":             {z, regionalLayout("a", "a", "b", "b", "c").WithMonitorCount(3)},
		"single host":          {z, c.WithInitialOSDs(OSDConfig{Zone: "a", Host: "same"}, OSDConfig{Zone: "a", Host: "same"}, OSDConfig{Zone: "b"}, OSDConfig{Zone: "b"})},
		"other root":           {z, c.WithInitialOSDs(append(slices.Repeat([]OSDConfig{{Zone: "a", Root: "other"}}, 4), slices.Repeat([]OSDConfig{{Zone: "b"}}, 4)...)...)},
		"weight":               {z, weights(4, 5)},
		"no osds":              {z, ClusterConfig{}.WithMonitorCount(3).WithNoInitialOSDs()},
		"no mgr":               {z, c.WithNoInitialManagers()},
		"defaults":             {z, c.WithPoolDefaults(2, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := resolve(tc.zones, tc.layout); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("want invalid request, got %v", err)
			}
		})
	}
	if _, err := resolve(z, c, WithZoneConfig(ZoneConfig{}.WithStretchMode("c"))); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("duplicate stretch setting: %v", err)
	}
	s, err := resolve(z, c.WithPools(PoolConfig{Name: "data"}))
	if err != nil {
		t.Fatal(err)
	}
	if p := s.pools[0]; p.Replicas != 4 || p.MinSize != 2 || p.FailureDomain != "host" {
		t.Fatal(p)
	}
	ordinary, err := resolve(regionalZones(), regionalLayout("a", "b").WithPools(PoolConfig{Name: "data"}))
	if err != nil {
		t.Fatal(err)
	}
	if p := ordinary.pools[0]; p.Replicas != 2 || p.MinSize != 1 || p.FailureDomain != "osd" {
		t.Fatal(p)
	}
	control := &poolFixtureContainer{}
	cluster := &Container{Container: control, settings: s}
	for _, p := range []PoolConfig{{Replicas: 3}, {MinSize: 1}, {FailureDomain: "zone"}, {DeviceClass: "ssd"}, {CRUSHRoot: "other"}, {ErasureCode: &ErasureCodeConfig{K: 2, M: 1}}} {
		p.Name = "conflict"
		if _, err := resolve(z, c.WithPools(p)); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("initial %+v: %v", p, err)
		}
		if _, err := cluster.CreatePool(t.Context(), p); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "stretch mode") || len(control.Calls) != 0 {
			t.Fatalf("later %+v: %v, commands %v", p, err, control.Calls)
		}
	}
}
