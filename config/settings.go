package config

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Keep the wire names separate from the legacy layout. Both paths feed
// the same option builders, including presence-sensitive zero values.
type clusterSettings struct {
	MonitorCount, ManagerCount, OSDCount *int
	NoInitialManagers, NoInitialOSDs     *bool
	InitialOSDs                          []ceph.OSDConfig
	DefaultCRUSHRoot                     *string
	PoolDefaults                         *struct{ Replicas, MinSize int }
	Pools                                []ceph.PoolConfig
	ImageOptions                         struct {
		ImageSet              *ceph.ImageSet
		CephFSImage, RGWImage *string
	}
	StartupTimeout *string
	ManagerPorts   []int
	HostNetwork    *bool
	ConfigFile     []struct{ Text, Ref *string }
	Customizers    []string
	OSDStorage     storage
	MonitorStorage struct {
		Volume          *bool
		FilesystemLimit *int64
	}
	NetworkConfig struct {
		HostAddress, AddressFamily, MessengerMode *string
		SeparateClusterNetwork                    *bool
		MessengerPolicy                           *ceph.MessengerPolicy
	}
	ZoneConfig struct {
		HelperImage, QuorumZone, StretchMode               *string
		Zones                                              []string
		MonitorZones, ManagerZones, MDSZones, GatewayZones []ceph.DaemonZone
	}
	ClockConfig struct {
		HelperImage *string
		Monitors    []string
	}
	AuthConfig *auth
	RBD        *struct{ Pools []ceph.PoolConfig }
	CephFS     *struct{ Filesystems []cephfs.Config }
	RGW        *struct{ Gateways []gateway }
}

func setting(root, legacy, current string) string {
	if root == "$" {
		return root + "." + legacy
	}
	return root + "." + current
}

func (s clusterSettings) apply(d *clusterInput) error {
	d.Monitors = s.MonitorCount
	if s.ManagerCount != nil || s.NoInitialManagers != nil {
		d.Managers = &managers{Count: s.ManagerCount, None: s.NoInitialManagers}
	}
	if s.OSDCount != nil || s.NoInitialOSDs != nil || s.InitialOSDs != nil {
		d.OSDs = &osds{Count: s.OSDCount, None: s.NoInitialOSDs, Layout: s.InitialOSDs}
	}
	d.DefaultCRUSHRoot, d.PoolDefaults, d.Pools = s.DefaultCRUSHRoot, s.PoolDefaults, s.Pools
	d.Images.Set = s.ImageOptions.ImageSet
	d.Images.CephFS, d.Images.RGW = s.ImageOptions.CephFSImage, s.ImageOptions.RGWImage
	d.StartupTimeout, d.ManagerPorts = s.StartupTimeout, s.ManagerPorts
	d.ConfigFiles, d.Customizers = s.ConfigFile, s.Customizers
	d.OSDStorage, d.MonitorStorage = s.OSDStorage, s.MonitorStorage
	n := s.NetworkConfig
	d.Network = network{HostNetwork: s.HostNetwork, HostAddress: n.HostAddress, AddressFamily: n.AddressFamily, MessengerMode: n.MessengerMode, SeparateClusterNetwork: n.SeparateClusterNetwork, MessengerPolicy: n.MessengerPolicy}
	z := s.ZoneConfig
	d.Zones.HelperImage, d.Zones.QuorumZone, d.Zones.Names = z.HelperImage, z.QuorumZone, z.Zones
	d.Zones.Monitors, d.Zones.Managers = z.MonitorZones, z.ManagerZones
	d.Zones.MDS, d.Zones.Gateways = z.MDSZones, z.GatewayZones
	d.stretchMode = z.StretchMode
	d.ClockHelperImage, d.ClockMonitors = s.ClockConfig.HelperImage, s.ClockConfig.Monitors
	d.Auth = s.AuthConfig
	if s.RBD != nil {
		if s.RBD.Pools == nil {
			return fmt.Errorf("$.Cluster.RBD.Pools: required")
		}
		d.RBD = s.RBD.Pools
	}
	if s.CephFS != nil {
		if len(s.CephFS.Filesystems) == 0 {
			return fmt.Errorf("$.Cluster.CephFS.Filesystems: expected nonempty list")
		}
		d.CephFS = s.CephFS.Filesystems
	}
	if s.RGW != nil {
		if len(s.RGW.Gateways) == 0 {
			return fmt.Errorf("$.Cluster.RGW.Gateways: expected nonempty list")
		}
		d.RGW = s.RGW.Gateways
	}
	return nil
}

type multisiteSettings struct {
	Config *struct {
		Source, Destination, SourceZone, DestinationZone string
		Realm, SetupImage, Zonegroup                     string
		Timing                                           realmTiming
	}
	TopologyConfig *struct {
		Realm, SetupImage, Zonegroup    string
		Timing                          realmTiming
		Zones                           []site
		MetadataMaster, MasterZonegroup *string
		Zonegroups                      []struct {
			Name, MasterZone string
			Zones            []site
		}
	}
}

func (s multisiteSettings) apply(d *realm) (string, error) {
	if (s.Config == nil) == (s.TopologyConfig == nil) {
		return "", fmt.Errorf("$.RGWMultisite: choose Config or TopologyConfig")
	}
	if c := s.Config; c != nil {
		d.Realm, d.SetupImage, d.Zonegroup, d.Timing = c.Realm, c.SetupImage, c.Zonegroup, c.Timing
		d.Pair = &struct{ Source, Destination, SourceZone, DestinationZone string }{c.Source, c.Destination, c.SourceZone, c.DestinationZone}
		return "$.RGWMultisite.Config", nil
	}
	t := s.TopologyConfig
	d.Realm, d.SetupImage, d.Zonegroup, d.Timing = t.Realm, t.SetupImage, t.Zonegroup, t.Timing
	d.Zones, d.Zonegroups = t.Zones, t.Zonegroups
	d.MetadataMaster, d.MasterZonegroup = t.MetadataMaster, t.MasterZonegroup
	return "$.RGWMultisite.TopologyConfig", nil
}
