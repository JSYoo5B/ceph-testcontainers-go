package config

import (
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// Decode reads one v1 Cluster document (JSON or YAML) and returns a reusable initial
// cluster option. Run checks the combined layout, images and service settings
// before allocation. Decode does not retain data or read any files.
// Supply at most one Bindings for named inputs. Run reads bound files
// during option preparation and invokes customizers on the first MON.
// Decode refusals match ceph.ErrInvalidRequest.
//
//purpose:construction
func Decode(data []byte, inputs ...Bindings) (testcontainers.ContainerCustomizer, error) {
	opt, err := decode(data, inputs)
	if err != nil {
		return nil, servicehook.Invalid(err)
	}
	return opt, nil
}

func decode(data []byte, inputs []Bindings) (testcontainers.ContainerCustomizer, error) {
	if len(inputs) > 1 {
		return nil, fmt.Errorf("expected at most one set of bindings")
	}
	var b Bindings
	if len(inputs) == 1 {
		b = inputs[0]
	}
	d, root, err := parse(data)
	if err != nil {
		return nil, err
	}
	n, err := d.Network.config(setting(root, "Network", "NetworkConfig"))
	if err != nil {
		return nil, err
	}
	if d.OSDStorage.Volume != nil && !*d.OSDStorage.Volume {
		return nil, fmt.Errorf("%s.OSDStorage.Volume: expected true", root)
	}
	var mon ceph.MonitorStorage
	if v := d.MonitorStorage.Volume; v != nil {
		if !*v {
			return nil, fmt.Errorf("%s.MonitorStorage.Volume: expected true", root)
		}
		mon = mon.WithVolume()
	}
	if v := d.MonitorStorage.FilesystemLimit; v != nil {
		mon = mon.WithFilesystemLimit(*v)
	}
	opts := []ceph.Option{ceph.WithClusterConfig(d.cluster()), ceph.WithOSDStorage(d.OSDStorage.config()), ceph.WithMonitorStorage(mon), ceph.WithNetworkConfig(n), ceph.WithZoneConfig(d.zones())}
	if d.ClockHelperImage != nil {
		opts = append(opts, ceph.WithClockConfig(ceph.ClockConfig{}.WithHelperImage(*d.ClockHelperImage)))
	}
	if d.ClockMonitors != nil {
		opts = append(opts, ceph.WithClockConfig(ceph.ClockConfig{}.WithMonitors(d.ClockMonitors...)))
	}
	if a := d.Auth; a != nil {
		cfg := ceph.AuthConfig{KeyType: a.KeyType, ServiceCipher: a.ServiceCipher, PreferredCipher: a.PreferredCipher, AllowedCiphers: a.AllowedCiphers}
		// Both durations were checked during structural validation.
		if a.MonTicketTTL != nil {
			cfg.MonTicketTTL, _ = time.ParseDuration(*a.MonTicketTTL)
		}
		if a.ServiceTicketTTL != nil {
			cfg.ServiceTicketTTL, _ = time.ParseDuration(*a.ServiceTicketTTL)
		}
		opts = append(opts, ceph.WithAuthConfig(cfg))
	}
	if d.RBD != nil {
		opts = append(opts, rbd.WithPools(d.RBD...))
	}
	if d.CephFS != nil {
		opts = append(opts, cephfs.WithFilesystems(d.CephFS...))
	}
	if d.RGW != nil {
		var gateways []rgw.Config
		for i, g := range d.RGW {
			cfg := rgw.Config{Name: g.Name, Realm: g.Realm, Zonegroup: g.Zonegroup, Zone: g.Zone, Region: g.Region, SkipUserCreation: g.SkipUserCreation}
			if g.TLS != nil {
				tls, ok := b.TLS[*g.TLS]
				if !ok || *g.TLS == "" {
					return nil, fmt.Errorf("%s[%d].TLS: missing binding", setting(root, "RGW", "RGW.Gateways"), i)
				}
				cfg.TLS = &tls
			}
			gateways = append(gateways, cfg)
		}
		opts = append(opts, rgw.WithGateways(gateways...))
	}
	return d.execution(root, opts, b)
}

func (d document) cluster() ceph.ClusterConfig {
	var c ceph.ClusterConfig
	if d.Monitors != nil {
		c = c.WithMonitorCount(*d.Monitors)
	}
	if m := d.Managers; m != nil {
		if m.Count != nil {
			c = c.WithManagerCount(*m.Count)
		} else {
			c = c.WithNoInitialManagers()
		}
	}
	if o := d.OSDs; o != nil {
		switch {
		case o.Count != nil:
			c = c.WithOSDCount(*o.Count)
		case o.None != nil:
			c = c.WithNoInitialOSDs()
		default:
			c = c.WithInitialOSDs(o.Layout...)
		}
	}
	if d.DefaultCRUSHRoot != nil {
		c = c.WithDefaultCRUSHRoot(*d.DefaultCRUSHRoot)
	}
	if p := d.PoolDefaults; p != nil {
		c = c.WithPoolDefaults(p.Replicas, p.MinSize)
	}
	if d.Pools != nil {
		c = c.WithPools(d.Pools...)
	}
	return c
}

func (d document) zones() ceph.ZoneConfig {
	var c ceph.ZoneConfig
	z := d.Zones
	if z.HelperImage != nil {
		c = c.WithHelperImage(*z.HelperImage)
	}
	if z.Names != nil {
		c = c.WithZones(z.Names...)
	}
	if z.Monitors != nil {
		c = c.WithMonitorZones(z.Monitors...)
	}
	if z.MDS != nil {
		c = c.WithMDSZones(z.MDS...)
	}
	if z.Gateways != nil {
		c = c.WithGatewayZones(z.Gateways...)
	}
	if z.Managers != nil {
		c = c.WithManagerZones(z.Managers...)
	}
	if z.QuorumZone != nil {
		c = c.WithQuorumZone(*z.QuorumZone)
	}
	return c
}

// An empty name still selects stretch mode, so Run refuses it.
func (c clusterInput) zones() ceph.ZoneConfig {
	z := c.document.zones()
	if c.stretchMode != nil {
		z = z.WithStretchMode(*c.stretchMode)
	}
	return z
}

func (s storage) config() ceph.OSDStorage {
	var c ceph.OSDStorage
	if s.Volume != nil {
		c = c.WithVolume()
	}
	if s.BlockSize != nil {
		c = c.WithBlockSize(*s.BlockSize)
	}
	if s.InMemory != nil {
		c = c.WithInMemory(*s.InMemory)
	}
	if s.FilesystemLimit != nil {
		c = c.WithFilesystemLimit(*s.FilesystemLimit)
	}
	if s.ObjectStore != nil {
		c = c.WithObjectStore(*s.ObjectStore)
	}
	if s.StartupBenchmark != nil {
		c = c.WithStartupBenchmark(*s.StartupBenchmark)
	}
	return c
}

func (n network) config(root string) (ceph.NetworkConfig, error) {
	var c ceph.NetworkConfig
	if n.HostAddress != nil {
		c = c.WithHostAddress(*n.HostAddress)
	}
	if n.AddressFamily != nil {
		f, ok := map[string]ceph.AddressFamily{"ipv4": ceph.AddressIPv4, "ipv6": ceph.AddressIPv6, "mapped": ceph.AddressIPv4MappedIPv6, "dual": ceph.AddressDualStack}[*n.AddressFamily]
		if !ok {
			return c, fmt.Errorf("%s.AddressFamily: unknown family", root)
		}
		c = c.WithAddressFamily(f)
	}
	if n.MessengerMode != nil {
		m, ok := map[string]ceph.MessengerMode{"default": ceph.MessengerDefault, "v2Only": ceph.MessengerV2Only, "v2Secure": ceph.MessengerV2Secure}[*n.MessengerMode]
		if !ok {
			return c, fmt.Errorf("%s.MessengerMode: unknown mode", root)
		}
		c = c.WithMessengerMode(m)
	}
	if n.SeparateClusterNetwork != nil {
		if !*n.SeparateClusterNetwork {
			return c, fmt.Errorf("%s.SeparateClusterNetwork: expected true", root)
		}
		c = c.WithSeparateClusterNetwork()
	}
	if n.MessengerPolicy != nil {
		c = c.WithMessengerPolicy(*n.MessengerPolicy)
	}
	return c, nil
}
