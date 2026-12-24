package config

import (
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

type site struct{ Name, Zonegroup, Cluster string }

type realmTiming struct {
	IncrementalSync bool
	SyncLeasePeriod *string
}

type realm struct {
	Version                         int
	Realm, SetupImage, Zonegroup    string
	Timing                          realmTiming
	Pair                            *struct{ Source, Destination, SourceZone, DestinationZone string }
	Zones                           []site
	MetadataMaster, MasterZonegroup *string
	Zonegroups                      []struct {
		Name, MasterZone string
		Zones            []site
	}
}

// MultisiteBindings supplies caller-owned cluster handles by document name.
type MultisiteBindings struct{ Clusters map[string]*ceph.Container }

// DecodeMultisite binds one version 1 RGW realm document to independent
// storage clusters for multisite.Run. Each Cluster reference selects a
// caller-owned live handle. Run validates native prerequisites and retains
// its usual partial fixture and cleanup contract. DecodeMultisite refusals
// match ceph.ErrInvalidRequest.
//
//purpose:construction
func DecodeMultisite(data []byte, bindings MultisiteBindings) (multisite.Option, error) {
	opt, err := decodeMultisite(data, bindings.Clusters)
	if err != nil {
		return multisite.Option{}, servicehook.Invalid(err)
	}
	return opt, nil
}

func decodeMultisite(data []byte, clusters map[string]*ceph.Container) (multisite.Option, error) {
	d, root, err := read[realm](data)
	if err != nil {
		return multisite.Option{}, err
	}
	timing := multisite.TimingProfile{IncrementalSync: d.Timing.IncrementalSync}
	if v := d.Timing.SyncLeasePeriod; v != nil {
		duration, err := time.ParseDuration(*v)
		if err != nil || duration < 0 {
			return multisite.Option{}, fmt.Errorf("%s.Timing.SyncLeasePeriod: expected nonnegative duration", root)
		}
		timing.SyncLeasePeriod = duration
	}
	used := make(map[*ceph.Container]bool)
	bind := func(name, path string) (*ceph.Container, error) {
		c := clusters[name]
		if name == "" || c == nil || used[c] {
			return nil, fmt.Errorf("%s: expected a distinct bound cluster", path)
		}
		used[c] = true
		return c, nil
	}
	if pair := d.Pair; pair != nil {
		if d.Zones != nil || d.Zonegroups != nil || d.MetadataMaster != nil || d.MasterZonegroup != nil {
			return multisite.Option{}, fmt.Errorf("%s.Pair: cannot combine with topology selectors", root)
		}
		src, err := bind(pair.Source, setting(root, "Pair.Source", "Source"))
		if err != nil {
			return multisite.Option{}, err
		}
		dst, err := bind(pair.Destination, setting(root, "Pair.Destination", "Destination"))
		if err != nil {
			return multisite.Option{}, err
		}
		return multisite.WithConfig(multisite.Config{Source: src, Destination: dst, SourceZone: pair.SourceZone, DestinationZone: pair.DestinationZone, Realm: d.Realm, Zonegroup: d.Zonegroup, SetupImage: d.SetupImage, Timing: timing}), nil
	}
	zones := func(sites []site, path string) ([]multisite.ZoneConfig, error) {
		if len(sites) == 0 {
			return nil, fmt.Errorf("%s: expected nonempty zones", path)
		}
		var out []multisite.ZoneConfig
		for i, s := range sites {
			c, err := bind(s.Cluster, fmt.Sprintf("%s[%d].Cluster", path, i))
			if err != nil {
				return nil, err
			}
			out = append(out, multisite.ZoneConfig{Name: s.Name, Zonegroup: s.Zonegroup, Cluster: c})
		}
		return out, nil
	}
	cfg := multisite.TopologyConfig{Realm: d.Realm, SetupImage: d.SetupImage, Timing: timing}
	switch {
	case d.Zones != nil && d.Zonegroups == nil && d.MasterZonegroup == nil:
		cfg.Zonegroup = d.Zonegroup
		if d.MetadataMaster != nil {
			cfg.MetadataMaster = *d.MetadataMaster
		}
		cfg.Zones, err = zones(d.Zones, root+".Zones")
		if err != nil {
			return multisite.Option{}, err
		}
	case len(d.Zonegroups) > 0 && d.Zones == nil && d.Zonegroup == "" && d.MetadataMaster == nil:
		if d.MasterZonegroup != nil {
			cfg.MasterZonegroup = *d.MasterZonegroup
		}
		for i, g := range d.Zonegroups {
			members, err := zones(g.Zones, fmt.Sprintf("%s.Zonegroups[%d].Zones", root, i))
			if err != nil {
				return multisite.Option{}, err
			}
			cfg.Zonegroups = append(cfg.Zonegroups, multisite.ZonegroupConfig{Name: g.Name, MasterZone: g.MasterZone, Zones: members})
		}
	default:
		return multisite.Option{}, fmt.Errorf("%s: choose one layout with matching master selectors", root)
	}
	if len(used) < 2 {
		return multisite.Option{}, fmt.Errorf("%s: need at least two storage clusters", root)
	}
	return multisite.WithTopologyConfig(cfg), nil
}
