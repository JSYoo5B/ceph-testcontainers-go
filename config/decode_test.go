package config

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

func example(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("examples/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Each example file stands for Go options. A setting of the file that the case
// does not name fails the comparison. TestEquivalentDocuments compares the
// other formats of the same example.
func TestExampleSettings(t *testing.T) {
	// goOptions are the configurations that decode passes to the Go options.
	type goOptions struct {
		cluster ceph.ClusterConfig
		zones   ceph.ZoneConfig
		network ceph.NetworkConfig
		rest    document
	}
	pointer := func(s string) *string { return &s }
	hosts := ceph.ClusterConfig{}.WithMonitorCount(3).
		WithInitialOSDs(ceph.OSDConfig{Host: "h1"}, ceph.OSDConfig{Host: "h2"}, ceph.OSDConfig{Host: "h3"}).
		WithPoolDefaults(3, 2).WithPools(ceph.PoolConfig{Name: "app-data", Application: "rados", FailureDomain: "host"})
	regions := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).
		WithInitialOSDs(ceph.OSDConfig{Host: "east-1", Zone: "east"}, ceph.OSDConfig{Host: "west-1", Zone: "west"}, ceph.OSDConfig{Host: "central-1", Zone: "central"}).
		WithPoolDefaults(3, 2).WithPools(ceph.PoolConfig{Name: "regional", Application: "rados", FailureDomain: "zone"})
	zones := ceph.ZoneConfig{}.WithZones("east", "west", "central").WithQuorumZone("central").
		WithHelperImage("ghcr.io/jsyoo5b/ceph-testcontainers-netem:v1").
		WithMonitorZones(ceph.DaemonZone{Name: "a", Zone: "east"}, ceph.DaemonZone{Name: "b", Zone: "west"}, ceph.DaemonZone{Name: "c", Zone: "central"}).
		WithManagerZones(ceph.DaemonZone{Name: "a", Zone: "east"}, ceph.DaemonZone{Name: "b", Zone: "west"}).
		WithMDSZones(ceph.DaemonZone{Name: "a", Zone: "east"}, ceph.DaemonZone{Name: "tc-cephfs-1", Zone: "west"}).
		WithGatewayZones(ceph.DaemonZone{Name: "edge", Zone: "west"})
	for name, want := range map[string]goOptions{
		"minimal": {},
		"quorum":  {cluster: ceph.ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs()},
		"hosts":   {cluster: hosts},
		"volumes": {rest: document{RBD: []ceph.PoolConfig{{Name: "volumes"}}}},
		"regions": {
			cluster: regions, zones: zones,
			network: ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressIPv4).WithSeparateClusterNetwork(),
			rest: document{
				StartupTimeout: pointer("6m"),
				ConfigFiles:    []struct{ Text, Ref *string }{{Text: pointer("[osd]\nosd_max_pg_per_osd_hard_ratio = 7\n")}},
				CephFS:         []cephfs.Config{{StandbyMDS: 1, StandbyReplay: true}},
				RGW:            []gateway{{}, {Name: "edge"}},
			},
		},
	} {
		d, root, err := parse(example(t, name))
		if err != nil {
			t.Fatal(err)
		}
		got := goOptions{cluster: d.cluster(), zones: d.zones(), rest: d.document}
		if got.network, err = d.Network.config(root); err != nil {
			t.Fatal(err)
		}
		r := &got.rest
		r.Version, r.Network = 0, network{}
		r.Monitors, r.Managers, r.OSDs, r.PoolDefaults, r.Pools = nil, nil, nil, nil, nil
		r.Zones = document{}.Zones
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: settings %+v, want %+v", name, got, want)
		}
	}
}

func TestDocuments(t *testing.T) {
	b := []byte(`{"Version":1,"Pools":[],"RBD":[],"OSDs":{"Layout":[{"Host":"a"},{"Host":"b"},{"Host":"c"}]},"CephFS":[{"AdditionalDataPools":[{"Name":"archive","ErasureCode":{"K":2,"M":1,"AllowOverwrites":true}}]}],"RGW":[{"SkipUserCreation":true}]}`)
	opt, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	// Run resolves all service and pool options before checking cancellation.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ceph.Run(ctx, "unused", opt); !errors.Is(err, context.Canceled) {
		t.Fatalf("sample rejected during option resolution: %v", err)
	}
	a, _, err := parse(b)
	if err != nil {
		t.Fatal(err)
	}
	a.OSDs.Layout[0].Host = "b"
	a.CephFS[0].AdditionalDataPools[0].ErasureCode.K = 9
	d, _, err := parse(b)
	clear(b)
	if err != nil || d.OSDs.Layout[0].Host != "a" || d.CephFS[0].AdditionalDataPools[0].ErasureCode.K != 2 || !d.RGW[0].SkipUserCreation || d.Pools == nil || d.RBD == nil {
		t.Fatal(d, err)
	}
}

func TestRejected(t *testing.T) {
	for input, path := range map[string]string{
		`{"Version":2,"Future":true}`:          "$.Version",
		`{"Future":{"Version":1},"Version":2}`: "$.Version",
		`{"Version":1,"V\u0065rsion":2}`:       "duplicate",
		`{"Version":2,"Version":1}`:            "duplicate",
		`{}`:                                   "$.cephtestcontainers", `{"Version":2}`: "Version", `{"Version":1}{}`: "trailing", `{"Version":1}x`: "trailing",
		`{"Version":1,"version":1}`: "unknown", `{"Version":1,"OSDs":{"Layout":[{},{"Host":"private","H\u006fst":"x"}]}}`: "Layout[1].Host",
		`{"Version":1,"OSDs":{"Layout":[{},{"private":true}]}}`:        "Layout[1]",
		`{"Version":1,"Auth":{"MonTicketTTL":"private"}}`:              "MonTicketTTL",
		`{"Version":1,"OSDStorage":{"BlockSize":9223372036854775808}}`: "BlockSize",
		`{"Version":1,"Monitors":"3"}`:                                 "Monitors", `{"Version":1,"Monitors":1e2}`: "Monitors",
		`{"Version":1,"Managers":{"None":false}}`: "Managers",
		`{"Version":1,"OSDs":null}`:               "OSDs", `{"Version":1,"OSDs":{}}`: "OSDs",
		`{"Version":1,"OSDs":{"Count":0}}`: "OSDs", `{"Version":1,"OSDs":{"Layout":[]}}`: "OSDs",
		`{"Version":1,"OSDs":{"Count":1,"Layout":[{}]}}`: "OSDs",
		`{"Version":1,"RGW":[]}`:                         "RGW", `{"Version":1,"CephFS":[]}`: "CephFS",
		`{"Version":1,"Network":{"MessengerPolicy":{"Monitors":[]}}}`: "MessengerPolicy",
	} {
		if _, err := Decode([]byte(input)); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s: %v", input, err)
		}
	}
}
