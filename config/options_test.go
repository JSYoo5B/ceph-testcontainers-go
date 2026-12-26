package config_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func option(t *testing.T, fields string) testcontainers.ContainerCustomizer {
	t.Helper()
	b := []byte(`{"Version":1,` + fields + `}`)
	opt, err := config.Decode(b)
	clear(b)
	if err != nil {
		t.Fatal(err)
	}
	return opt
}

// Run resolves the complete request before checking cancellation. A valid
// request must reach cancellation and neither path may allocate anything.
func request(t *testing.T, want error, opts ...testcontainers.ContainerCustomizer) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c, err := ceph.Run(ctx, image, opts...)
	if c != nil || !errors.Is(err, want) {
		t.Fatalf("want %v and nil cluster, got %v, %v", want, err, c)
	}
}

func TestOwnership(t *testing.T) {
	for _, tc := range []struct {
		fields string
		opt    ceph.Option
	}{
		{`"Monitors":1`, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(1))},
		{`"Managers":{"None":true}`, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithManagerCount(1))},
		{`"OSDs":{"None":true}`, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2))},
		{`"Pools":[]`, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools())},
		{`"OSDStorage":{"StartupBenchmark":"native"}`, ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkNative))},
		{`"MonitorStorage":{"Volume":true}`, ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume())},
		{`"Network":{"AddressFamily":"ipv4"}`, ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressIPv4))},
		{`"Auth":{}`, ceph.WithAuthConfig(ceph.AuthConfig{})},
		{`"RBD":[]`, rbd.WithPools()},
		{`"CephFS":[{}]`, cephfs.WithFilesystems()},
		{`"RGW":[{}]`, rgw.WithGateways()},
	} {
		t.Run(tc.fields, func(t *testing.T) {
			doc := option(t, tc.fields)
			request(t, context.Canceled, doc)
			request(t, ceph.ErrInvalidRequest, doc, tc.opt)
			request(t, ceph.ErrInvalidRequest, tc.opt, doc)
			request(t, ceph.ErrInvalidRequest, doc, doc)
		})
	}
	request(t, context.Canceled, ceph.WithAuthConfig(ceph.AuthConfig{}), ceph.WithAuthConfig(ceph.AuthConfig{}), rbd.WithPools(), rbd.WithPools())
}

func TestCombinedSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ceph.conf")
	if err := os.WriteFile(path, []byte("[osd]\nosd_max_pg_per_osd_hard_ratio = 7\n"), 0600); err != nil {
		t.Fatal(err)
	}
	doc := option(t, `"Monitors":1,"Managers":{"Count":1},"PoolDefaults":{"Replicas":1,"MinSize":1},"RBD":[{"Name":"volumes"}],"Network":{"MessengerMode":"v2Only","MessengerPolicy":{"Monitors":["secure","crc"]}},"Auth":{"KeyType":"aes","AllowedCiphers":["aes"],"MonTicketTTL":"10.5s"},"OSDStorage":{"BlockSize":1073741824,"ObjectStore":"bluestore","StartupBenchmark":"skip"}`)
	goOpt := ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))
	request(t, context.Canceled, doc, goOpt, ceph.WithConfigFile(path))
	request(t, context.Canceled, ceph.WithConfigFile(path), goOpt, doc)
	request(t, ceph.ErrInvalidRequest, doc, ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: "example.org/other:v1"})))
	request(t, context.Canceled, doc)
	if err := os.WriteFile(path, []byte("[global]\nfsid = forbidden\n"), 0600); err != nil {
		t.Fatal(err)
	}
	request(t, ceph.ErrInvalidRequest, doc, ceph.WithConfigFile(path))
	for _, fields := range []string{
		`"OSDs":{"None":true},"RBD":[]`, `"Managers":{"None":true},"CephFS":[{}]`, `"Managers":{"None":true},"RGW":[{}]`,
		`"OSDs":{"Layout":[{"Host":"a"},{"Host":"a"},{"Host":"c"}]},"Pools":[{"Name":"data","Replicas":3,"FailureDomain":"host"}]`,
		`"OSDs":{"Layout":[{"Zone":"eats"}]}`, `"ClockMonitors":["a"]`, `"MonitorStorage":{"FilesystemLimit":0}`,
	} {
		request(t, ceph.ErrInvalidRequest, option(t, fields))
	}
	placement := option(t, `"OSDs":{"Layout":[{"Zone":"east"}]},"Zones":{"Monitors":[{"Name":"a","Zone":"east"}],"Managers":[{"Name":"a","Zone":"west"}],"QuorumZone":"east"}`)
	zones := ceph.WithZoneConfig(ceph.ZoneConfig{}.WithZones("east", "west").WithHelperImage(image))
	request(t, context.Canceled, zones, placement)
	request(t, ceph.ErrInvalidRequest, zones, placement, ceph.WithHostNetwork())
	request(t, context.Canceled, placement, zones)
	request(t, ceph.ErrInvalidRequest, zones, option(t, `"Zones":{"QuorumZone":"east"},"OSDs":{"Layout":[{"Zone":"eats"}]}`))
}

func TestWrapperDefaults(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	empty := option(t, `"RBD":[]`)
	if c, err := rbd.Run(ctx, image, empty, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "rbd"}))); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	noMgr := option(t, `"Managers":{"None":true}`)
	if c, err := cephfs.Run(ctx, image, noMgr); c != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
	if c, err := rgw.Run(ctx, image, noMgr); c != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
	if c, err := cephfs.Run(ctx, image, option(t, `"CephFS":[{"Name":"fs","NoInitialMDS":true}]`)); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if c, err := rgw.Run(ctx, image, option(t, `"RGW":[{"Name":"gw","SkipUserCreation":false}]`)); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestInitialServiceZones(t *testing.T) {
	const base = `"OSDs":{"Layout":[{"Zone":"a"}]},"Zones":{"Names":["a","b"],"QuorumZone":"a","HelperImage":"helper",`
	const services = `,"CephFS":[{"StandbyMDS":1,"StandbyReplay":true}],"RGW":[{}]`
	const mds = `"MDS":[{"Name":"tc-cephfs-1","Zone":"b"}]`
	const gateway = `"Gateways":[{"Name":"default","Zone":"a"}]`
	valid := option(t, base+mds+","+gateway+"}"+services)
	request(t, context.Canceled, valid)
	for _, other := range []ceph.ZoneConfig{ceph.ZoneConfig{}.WithGatewayZones(), ceph.ZoneConfig{}.WithMDSZones()} {
		request(t, ceph.ErrInvalidRequest, valid, ceph.WithZoneConfig(other))
		request(t, ceph.ErrInvalidRequest, ceph.WithZoneConfig(other), valid)
	}
	for _, bad := range []string{
		mds + "}", gateway + "}", mds + `},"CephFS":[{"NoInitialMDS":true}]`,
		`"MDS":[{"Name":"tc-cephfs-0","Zone":"a"}]}` + services,
		`"MDS":[{"Name":"a","Zone":"a"},{"Name":"a","Zone":"b"}]}` + services,
		`"MDS":[{"Name":"a","Zone":"c"}]}` + services,
		`"Gateways":[{"Name":"other","Zone":"a"}]}` + services,
		`"Gateways":[{"Name":"default","Zone":"c"}]}` + services,
		`"Gateways":[{"Name":"default","Zone":"a"},{"Name":"default","Zone":"a"}]}` + services,
	} {
		request(t, ceph.ErrInvalidRequest, option(t, base+bad))
	}
	placements := []ceph.DaemonZone{{Name: "files-2", Zone: "b"}}
	zones := ceph.ZoneConfig{}.WithMDSZones(placements...)
	placements[0].Name = "missing"
	request(t, context.Canceled, option(t, base+gateway+`},"RGW":[{}],"CephFS":[{"Name":"files","ActiveMDS":2,"StandbyMDS":1}]`), ceph.WithZoneConfig(zones))
}
