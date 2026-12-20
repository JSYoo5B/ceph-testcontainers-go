package topology

import (
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Pin fields of imported value types. A future Go member needs an explicit
// wire decision before it can become accepted input to a published version.
func TestVersionOneMembers(t *testing.T) {
	for typ, names := range map[reflect.Type][]string{
		reflect.TypeFor[ceph.ImageSet]():          {"Essential", "Client", "CephFS", "RBDAux", "RGW", "MGR", "All"},
		reflect.TypeFor[ceph.OSDConfig]():         {"Host", "Rack", "Zone", "Root", "DeviceClass"},
		reflect.TypeFor[ceph.DaemonZone]():        {"Name", "Zone"},
		reflect.TypeFor[ceph.MessengerPolicy]():   {"Monitors", "Managers", "OSDs"},
		reflect.TypeFor[ceph.PoolConfig]():        {"Name", "PGNum", "Replicas", "MinSize", "Application", "FailureDomain", "CRUSHRoot", "DeviceClass", "ErasureCode", "NoHashPSPool"},
		reflect.TypeFor[ceph.ErasureCodeConfig](): {"K", "M", "AllowOverwrites"},
		reflect.TypeFor[cephfs.Config]():          {"Name", "MetadataPool", "DataPool", "AdditionalDataPools", "ActiveMDS", "NoInitialMDS", "StandbyMDS", "StandbyReplay"},
	} {
		if typ.NumField() != len(names) {
			t.Errorf("review %s fields against v1", typ)
		}
		for _, name := range names {
			if f, ok := typ.FieldByName(name); !ok || f.Tag.Get("json") != "" {
				t.Errorf("review %s.%s against v1", typ, name)
			}
		}
	}
}

func TestGroupedValues(t *testing.T) {
	d, err := parse([]byte(`{
 "Version":1,"Monitors":3,"Managers":{"Count":2},"DefaultCRUSHRoot":"site",
 "OSDs":{"Layout":[{"Host":"h1","Rack":"r1","Zone":"east","DeviceClass":"ssd"},{"Host":"h2","Zone":"west"},{"Host":"h3","Zone":"east"}]},
 "Pools":[{"Name":"archive","PGNum":0,"NoHashPSPool":true,"ErasureCode":{"K":2,"M":1}}],
 "Zones":{"Names":["east","west"],"Monitors":[{"Name":"a","Zone":"west"}],"Managers":[],"QuorumZone":"east"},
 "Network":{"AddressFamily":"ipv4","MessengerMode":"v2Only","MessengerPolicy":{"OSDs":["secure","crc"]}},
 "OSDStorage":{"BlockSize":1073741824,"InMemory":4294967296,"ObjectStore":"bluestore","StartupBenchmark":"skip"}
 }`))
	if err != nil {
		t.Fatal(err)
	}
	want := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithDefaultCRUSHRoot("site").
		WithInitialOSDs(ceph.OSDConfig{Host: "h1", Rack: "r1", Zone: "east", DeviceClass: "ssd"}, ceph.OSDConfig{Host: "h2", Zone: "west"}, ceph.OSDConfig{Host: "h3", Zone: "east"}).
		WithPools(ceph.PoolConfig{Name: "archive", NoHashPSPool: true, ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1}})
	if !reflect.DeepEqual(d.cluster(), want) {
		t.Fatalf("cluster = %+v", d.cluster())
	}
	zones := ceph.ZoneConfig{}.WithZones("east", "west").WithMonitorZones(ceph.DaemonZone{Name: "a", Zone: "west"}).WithManagerZones([]ceph.DaemonZone{}...).WithQuorumZone("east")
	if !reflect.DeepEqual(d.zones(), zones) {
		t.Fatalf("zones = %+v", d.zones())
	}
	net, err := d.Network.config()
	policy := ceph.MessengerPolicy{OSDs: []ceph.MessengerConnectionMode{ceph.MessengerSecure, ceph.MessengerCRC}}
	if err != nil || !reflect.DeepEqual(net, ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressIPv4).WithMessengerMode(ceph.MessengerV2Only).WithMessengerPolicy(policy)) {
		t.Fatalf("network = %+v, %v", net, err)
	}
	if d.OSDStorage.config() != (ceph.OSDStorage{}.WithBlockSize(1 << 30).WithInMemory(4 << 30).WithObjectStore(ceph.OSDBlueStore).WithStartupBenchmark(ceph.OSDBenchmarkSkip)) {
		t.Fatal("OSD storage mapping")
	}
}

func TestPublicFiles(t *testing.T) {
	for _, name := range []string{"minimal", "quorum", "hosts", "volumes"} {
		if _, err := Decode(example(t, name)); err != nil {
			t.Fatal(name, err)
		}
	}
	for _, bad := range []string{
		`"Network":{"AddressFamily":"unknown"}`, `"Network":{"MessengerMode":"unknown"}`, `"Network":{"SeparateClusterNetwork":false}`,
		`"OSDStorage":{"Volume":false}`, `"MonitorStorage":{"Volume":false}`, `"Auth":{"ServiceTicketTTL":"-1s"}`,
		`"OSDs":{"Count":3,"Layout":[{},{},{}]}`, `"RGW":[{"TLS":{"PrivateKeyPEM":"secret"}}]`,
	} {
		if opt, err := Decode([]byte(`{"Version":1,` + bad + `}`)); !errors.Is(err, ceph.ErrInvalidRequest) || opt != nil {
			t.Fatalf("%s: expected classified refusal, got %v", bad, err)
		}
	}
}
