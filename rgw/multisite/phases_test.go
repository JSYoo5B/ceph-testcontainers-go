package multisite

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// rgwScriptCLI answers radosgw-admin by the operation words after the fixed
// connection prefix: replies prints a reply, fail exits 1 and anything else
// prints nothing. ops records every operation in order.
type rgwScriptCLI struct {
	testcontainers.Container
	replies map[string]string
	fail    map[string]bool
	ops     []string
}

func (c *rgwScriptCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	op := strings.Join(args, " ")
	if i := slices.Index(args, "--osd-pool-default-pgp-num"); i >= 0 && i+2 <= len(args) {
		op = strings.Join(args[i+2:], " ")
	}
	c.ops = append(c.ops, op)
	code, data, stream := 0, c.replies[op], stdcopy.Stdout
	if c.fail[op] {
		code, data, stream = 1, "injected failure", stdcopy.Stderr
	}
	var out bytes.Buffer
	header := [8]byte{byte(stream)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	out.Write(header[:])
	out.WriteString(data)
	return code, bytes.NewReader(out.Bytes()), nil
}

func newPhaseFixture(source, destination *rgwScriptCLI) *Fixture {
	f := newPairFixture(realmSpec{Realm: "realm", Zonegroup: "us", SourceZone: "a", DestinationZone: "b", destinationZonegroup: "us"})
	f.realm.sourceClient, f.realm.destinationClient = source, destination
	f.realm.system = systemKeys("ACCESS", "SECRET")
	return f
}

func TestRGWPairSpecFillsDefaultsAndMapsBothZonesToItsZonegroup(t *testing.T) {
	source, destination := &ceph.Container{}, &ceph.Container{}
	spec, err := pairSpec(Config{Source: source, Destination: destination, SetupImage: "setup"}, "abc")
	if err != nil {
		t.Fatal(err)
	}
	want := realmSpec{Source: source, Destination: destination, Realm: "tc-multicluster-abc", Zonegroup: "us-east-1", SourceZone: "tc-primary-abc",
		DestinationZone: "tc-secondary-abc", destinationZonegroup: "us-east-1", SetupImage: "setup", suffix: "abc"}
	if !reflect.DeepEqual(spec, want) {
		t.Fatalf("defaults = %+v, want %+v", spec, want)
	}
	kept, err := pairSpec(Config{Realm: "r", Zonegroup: "g", SourceZone: "a", DestinationZone: "b"}, "abc")
	if err != nil || kept.Realm != "r" || kept.Zonegroup != "g" || kept.destinationZonegroup != "g" || kept.SourceZone != "a" || kept.DestinationZone != "b" || len(kept.more) != 0 {
		t.Fatalf("explicit names were replaced: %+v, %v", kept, err)
	}
	if _, err := pairSpec(Config{SourceZone: "same", DestinationZone: "same"}, "abc"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("equal zones: %v", err)
	}
}

func TestRGWTopologySpecKeepsNamedZonesAndMapsTheFirstTwoToThePair(t *testing.T) {
	a, b, c := &ceph.Container{}, &ceph.Container{}, &ceph.Container{}
	spec, err := topologySpec(TopologyConfig{Zones: []ZoneConfig{{Name: "a", Cluster: a}, {Name: "b", Cluster: b}, {Name: "c", Cluster: c}}, MetadataMaster: "b", SetupImage: "setup"})
	if err != nil {
		t.Fatal(err)
	}
	if spec.Source != b || spec.SourceZone != "b" || spec.Destination != a || spec.DestinationZone != "a" || spec.Zonegroup != "us-east-1" ||
		spec.destinationZonegroup != "us-east-1" || spec.SetupImage != "setup" || len(spec.more) != 1 || spec.more[0].Name != "c" || spec.more[0].Cluster != c ||
		spec.Realm != "tc-multicluster-"+spec.suffix || spec.suffix == "" {
		t.Fatalf("topology spec %+v", spec)
	}
	groups, err := topologySpec(TopologyConfig{Realm: "r", Zonegroups: []ZonegroupConfig{{Name: "us", Zones: []ZoneConfig{{Name: "a"}}}, {Name: "eu", Zones: []ZoneConfig{{Name: "b"}}}}})
	if err != nil || groups.Realm != "r" || groups.Zonegroup != "us" || groups.destinationZonegroup != "eu" || len(groups.more) != 0 {
		t.Fatalf("zonegroup spec %+v, %v", groups, err)
	}
	// Unlike Config, a topology names every zone.
	if _, err := topologySpec(TopologyConfig{Zones: []ZoneConfig{{}, {Name: "b"}}}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("an unnamed zone: %v", err)
	}
}

// TestRGWMultisiteRefusesMisreadNamesBeforeAnyCommand puts each misread name
// in every name of both carriers. Run refuses it before it inspects a cluster
// or runs a command, so the fake clusters record nothing.
func TestRGWMultisiteRefusesMisreadNamesBeforeAnyCommand(t *testing.T) {
	cli := &rgwScriptCLI{}
	cluster := testhelper.TestCluster(cli, testhelper.TestConfig{})
	other := testhelper.TestCluster(cli, testhelper.TestConfig{})
	for _, name := range []string{"a\tb", "a\x01b", "-a", " a", "a "} {
		configs := map[string]Option{
			"Realm":           WithConfig(Config{Source: cluster, Destination: other, Realm: name}),
			"Zonegroup":       WithConfig(Config{Source: cluster, Destination: other, Zonegroup: name}),
			"SourceZone":      WithConfig(Config{Source: cluster, Destination: other, SourceZone: name}),
			"DestinationZone": WithConfig(Config{Source: cluster, Destination: other, DestinationZone: name}),
		}
		two := func(first string) []ZoneConfig {
			return []ZoneConfig{{Name: first, Cluster: cluster}, {Name: "b", Cluster: other}}
		}
		for field, config := range map[string]TopologyConfig{
			"Realm":                {Zones: two("a"), Realm: name},
			"Zonegroup":            {Zones: two("a"), Zonegroup: name},
			"MetadataMaster":       {Zones: two("a"), MetadataMaster: name},
			"ZoneConfig.Name":      {Zones: two(name)},
			"ZoneConfig.Zonegroup": {Zones: []ZoneConfig{{Name: "a", Zonegroup: name, Cluster: cluster}, {Name: "b", Cluster: other}}},
			"ZonegroupConfig.Name": {Zonegroups: []ZonegroupConfig{{Name: name, Zones: two("a")}}},
			"MasterZone":           {Zonegroups: []ZonegroupConfig{{Name: "us", MasterZone: name, Zones: two("a")}}},
			"MasterZonegroup":      {Zonegroups: []ZonegroupConfig{{Name: "us", Zones: two("a")}}, MasterZonegroup: name},
		} {
			configs["TopologyConfig."+field] = WithTopology(config)
		}
		for field, option := range configs {
			// An empty image stops pair setup before inspection if name validation is lost.
			f, err := Run(t.Context(), "", option)
			want := "invalid RGW realm/zone name"
			if strings.HasPrefix(field, "TopologyConfig.") {
				want = map[string]string{
					"TopologyConfig.Realm":                "invalid RGW realm name",
					"TopologyConfig.Zonegroup":            "invalid RGW zonegroup name",
					"TopologyConfig.MetadataMaster":       "metadata master must name",
					"TopologyConfig.ZoneConfig.Name":      "invalid RGW zone name",
					"TopologyConfig.ZoneConfig.Zonegroup": "flat RGW topology uses one zonegroup",
					"TopologyConfig.ZonegroupConfig.Name": "unique valid names",
					"TopologyConfig.MasterZone":           "zonegroup master must name",
					"TopologyConfig.MasterZonegroup":      "master zonegroup must name",
				}[field]
			}
			if f != nil || want == "" || err == nil || !strings.Contains(err.Error(), want) || !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Errorf("%s %q: fixture %v, error %v", field, name, f, err)
			}
		}
	}
	if len(cli.ops) != 0 {
		t.Fatalf("commands ran before the names were refused: %q", cli.ops)
	}
}

func TestRGWPairFixtureRecordsEachZonegroupMaster(t *testing.T) {
	same := newPairFixture(realmSpec{Zonegroup: "us", SourceZone: "a", DestinationZone: "b", destinationZonegroup: "us"})
	if len(same.topology.groupMasters) != 1 || same.topology.groupMasters["us"] != "a" || same.realm.zoneGroupName("b") != "us" || !same.topology.bootstrapStagingPending {
		t.Fatalf("one zonegroup: masters %v", same.topology.groupMasters)
	}
	split := newPairFixture(realmSpec{Zonegroup: "us", SourceZone: "a", DestinationZone: "b", destinationZonegroup: "eu"})
	if split.topology.groupMasters["us"] != "a" || split.topology.groupMasters["eu"] != "b" || split.realm.zoneGroupName("b") != "eu" {
		t.Fatalf("two zonegroups: masters %v", split.topology.groupMasters)
	}
}

func TestRGWJoinZoneCreatesAGroupOnlyForANewGroup(t *testing.T) {
	cli := &rgwScriptCLI{replies: map[string]string{"realm get": `{"id":"pulled-id"}`}}
	f := newPhaseFixture(cli, cli)
	if err := f.realm.joinZone(t.Context(), zoneJoin{client: cli, zone: "b", masterURL: "http://a:7480", endpoint: "http://b:7480"}); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"realm pull --url http://a:7480 --access-key ACCESS --secret SECRET",
		"realm default",
		"realm get",
		"zone create --realm-id pulled-id --access-key ACCESS --secret SECRET --endpoints http://b:7480",
		"period update --commit",
	}
	if !slices.Equal(cli.ops, want) {
		t.Fatalf("existing group join:\n%q\nwant\n%q", cli.ops, want)
	}
	cli.ops = nil
	if err := f.realm.joinZone(t.Context(), zoneJoin{client: cli, zone: "c", masterURL: "http://a:7480", endpoint: "http://c:7480", newGroup: "eu"}); err != nil {
		t.Fatal(err)
	}
	want = []string{
		"realm pull --url http://a:7480 --access-key ACCESS --secret SECRET",
		"realm default",
		"realm get",
		"zonegroup create --api-name eu --endpoints http://c:7480",
		"zone create --realm-id pulled-id --access-key ACCESS --secret SECRET --master --endpoints http://c:7480",
		"period update --commit",
	}
	if !slices.Equal(cli.ops, want) {
		t.Fatalf("new group join:\n%q\nwant\n%q", cli.ops, want)
	}
}

func TestRGWZoneCommandsStopAtTheFirstFailure(t *testing.T) {
	cli := &rgwScriptCLI{fail: map[string]bool{"realm default": true}}
	f := newPhaseFixture(cli, cli)
	if err := f.realm.joinZone(t.Context(), zoneJoin{client: cli, zone: "b", masterURL: "http://a:7480", endpoint: "http://b:7480"}); err == nil {
		t.Fatal("a failed realm default was ignored")
	}
	if len(cli.ops) != 2 {
		t.Fatalf("commands after the failure ran: %q", cli.ops)
	}
}

// A bridge zone serves its alias in the HTTP bridge, so its endpoint needs no
// reservation and its gateway starts through rgw.Start.
func TestRGWBridgeZoneEndpointIsItsAlias(t *testing.T) {
	endpoint, err := reserveZoneEndpoint(t.Context(), nil, false, "rgw-zone-x")
	if err != nil || endpoint.endpoint != "http://rgw-zone-x:7480" || endpoint.start != nil || endpoint.release != nil {
		t.Fatalf("bridge endpoint %+v: %v", endpoint, err)
	}
	endpoint.releaseUnused(t.Context())
}

// A zone's gateway starts through the starter of its reserved host port, so
// it binds the port that the zone was committed with.
func TestRGWZoneGatewayStartsOnItsReservedPort(t *testing.T) {
	f := newPhaseFixture(&rgwScriptCLI{}, &rgwScriptCLI{})
	var started []rgw.Config
	gateway := &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}
	start := func(_ context.Context, config rgw.Config, _ ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
		started = append(started, config)
		return gateway, nil
	}
	got, err := f.runGateway(t.Context(), "image", zoneCluster(), nil, "rgw-zone-x", "c", start)
	if err != nil || got != gateway || len(started) != 1 || started[0].Zone != "c" || started[0].Name != "rgw-zone-x" || !started[0].SkipUserCreation {
		t.Fatalf("gateway %v, starts %+v: %v", got, started, err)
	}
	// A failed start still returns the partial gateway for cleanup.
	failed := func(context.Context, rgw.Config, ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
		return gateway, errors.New("start RGW on host port 1: port is already allocated")
	}
	if got, err := f.runGateway(t.Context(), "image", zoneCluster(), nil, "rgw-zone-x", "c", failed); got != gateway || err == nil || !strings.Contains(err.Error(), "run RGW zone c") {
		t.Fatalf("failed start: %v %v", got, err)
	}
}

func pairIdentityCLIs() (*rgwScriptCLI, *rgwScriptCLI) {
	source := &rgwScriptCLI{replies: map[string]string{"realm get": `{"id":"realm-id"}`, "zone get": `{"id":"a-id"}`, "zonegroup get": `{"id":"us-id"}`}}
	destination := &rgwScriptCLI{replies: map[string]string{"realm get": `{"id":"realm-id"}`, "zone get": `{"id":"b-id"}`, "zonegroup get": `{"id":"us-id"}`}}
	return source, destination
}

func TestRGWPairIdentitiesRequireOneRealmAndDistinctZones(t *testing.T) {
	source, destination := pairIdentityCLIs()
	f := newPhaseFixture(source, destination)
	if err := f.recordPairIdentities(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.RealmID != "realm-id" || f.SourceZoneID != "a-id" || f.DestinationZoneID != "b-id" || f.topology.groupIDs["us"] != "us-id" {
		t.Fatalf("identities: realm %q zones %q/%q groups %v", f.RealmID, f.SourceZoneID, f.DestinationZoneID, f.topology.groupIDs)
	}
	for name, change := range map[string]func(source, destination *rgwScriptCLI){
		"malformed zone":       func(_, d *rgwScriptCLI) { d.replies["zone get"] = `not json` },
		"empty realm":          func(s, _ *rgwScriptCLI) { s.replies["realm get"] = `{}` },
		"foreign realm":        func(_, d *rgwScriptCLI) { d.replies["realm get"] = `{"id":"other"}` },
		"same zone":            func(_, d *rgwScriptCLI) { d.replies["zone get"] = `{"id":"a-id"}` },
		"no zonegroup":         func(_, d *rgwScriptCLI) { d.replies["zonegroup get"] = `{}` },
		"failed realm command": func(s, _ *rgwScriptCLI) { s.fail = map[string]bool{"realm get": true} },
	} {
		source, destination := pairIdentityCLIs()
		change(source, destination)
		if err := newPhaseFixture(source, destination).recordPairIdentities(t.Context()); err == nil {
			t.Fatalf("%s was accepted", name)
		}
	}
}

func TestRGWS3CredentialsRequireExactlyOneCompleteKey(t *testing.T) {
	cli := &rgwScriptCLI{replies: map[string]string{
		"user create --uid tc-user-abc --display-name Testcontainers multicluster S3 user": `{"keys":[{"access_key":"AK","secret_key":"SK"}]}`,
	}}
	f := newPhaseFixture(cli, cli)
	f.Source, f.Destination = &rgw.Gateway{}, &rgw.Gateway{}
	if err := f.issueS3Credentials(t.Context(), "abc"); err != nil {
		t.Fatal(err)
	}
	if f.Source.AccessKey != "AK" || f.Destination.SecretKey != "SK" {
		t.Fatal("both gateways must expose the issued key")
	}
	for _, reply := range []string{`{"keys":[]}`, `{"keys":[{"access_key":"AK"}]}`, `{"keys":[{"access_key":"A","secret_key":"S"},{"access_key":"B","secret_key":"T"}]}`, `[]`} {
		cli.replies["user create --uid tc-user-abc --display-name Testcontainers multicluster S3 user"] = reply
		f.Source, f.Destination = &rgw.Gateway{}, &rgw.Gateway{}
		if err := f.issueS3Credentials(t.Context(), "abc"); err == nil || f.Source.AccessKey != "" {
			t.Fatalf("credentials %s were accepted", reply)
		}
	}
}

func TestRGWNativeIDTreatsAnUnreadableDocumentAsMissing(t *testing.T) {
	cli := &rgwScriptCLI{replies: map[string]string{"zone get": `{"name":"a"}`, "realm get": `[`}, fail: map[string]bool{"zonegroup get": true}}
	f := newPhaseFixture(cli, cli)
	for entity, wantErr := range map[string]bool{"zone": false, "realm": false, "zonegroup": true} {
		id, err := f.realm.nativeID(t.Context(), cli, "a", entity)
		if id != "" || (err != nil) != wantErr {
			t.Fatalf("%s: id %q err %v", entity, id, err)
		}
	}
}

func TestRGWZoneAdditionRefusesBeforeCreatingAnything(t *testing.T) {
	cluster := &ceph.Container{}
	cases := map[string]struct {
		config      ZoneConfig
		createGroup bool
		change      func(*Fixture)
		want        string
	}{
		"invalid name":    {config: ZoneConfig{Name: " d"}, want: "invalid RGW zone"},
		"invalid group":   {config: ZoneConfig{Name: "d", Zonegroup: "-g"}, want: "invalid RGW zone"},
		"detached name":   {config: ZoneConfig{Name: "b"}, change: func(f *Fixture) { f.topology.removed = map[string]*rgwZoneRemoval{"b": {state: &rgwZoneState{}}} }, want: "retain configuration"},
		"pending removal": {config: ZoneConfig{Name: "d"}, change: func(f *Fixture) { f.topology.removed = map[string]*rgwZoneRemoval{"x": {state: &rgwZoneState{}}} }, want: "pending"},
		"detached cluster": {config: ZoneConfig{Name: "d", Cluster: cluster}, change: func(f *Fixture) {
			f.topology.removed = map[string]*rgwZoneRemoval{"x": {state: &rgwZoneState{cluster: cluster}, converged: true, gatewayRemoved: true, clientRemoved: true}}
		}, want: "storage clusters retain"},
		"unknown group":   {config: ZoneConfig{Name: "d", Zonegroup: "asia"}, want: "requires an owned zonegroup"},
		"known new group": {config: ZoneConfig{Name: "d", Zonegroup: "eu"}, createGroup: true, want: "requires an owned zonegroup"},
		"closed":          {config: ZoneConfig{Name: "d"}, change: func(f *Fixture) { f.closed = true }, want: "initialized and running"},
		"no credentials":  {config: ZoneConfig{Name: "d"}, change: func(f *Fixture) { f.realm.system = systemKeys(f.realm.systemAccess(), "") }, want: "initialized and running"},
		"already owned":   {config: ZoneConfig{Name: "a"}, want: "already owned"},
		"essential image": {config: ZoneConfig{Name: "d", Cluster: splitRoleCluster("image")}, want: "not its rgw image"},
	}
	for name, tc := range cases {
		f, cli, _, _, _ := rgwRemovalFixture(t)
		f.realm.system = systemKeys("ACCESS", "SECRET")
		if tc.change != nil {
			tc.change(f)
		}
		_, err := f.admitZoneAddition(t.Context(), "image", tc.config, tc.createGroup)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: got %v, want %q", name, err, tc.want)
		}
		if len(cli.calls) != 0 || len(f.topology.additional) != 1 {
			t.Fatalf("%s: a refused addition ran commands or registered a zone", name)
		}
	}
}

// splitRoleCluster is a cluster whose essential image is essential and whose
// RGW role has an image of its own.
func splitRoleCluster(essential string) *ceph.Container {
	return testhelper.TestCluster(nil, testhelper.TestConfig{Images: &ceph.ImageSet{Essential: essential, Client: essential, RGW: "rgw-role:test"}})
}

func TestRGWAdditionMasterRefusesANameInTheCommittedPeriod(t *testing.T) {
	f, _, _, _, _ := rgwRemovalFixture(t)
	master, err := f.additionMaster(t.Context(), "d")
	if err != nil || master.Name != "a" {
		t.Fatalf("master = %v, %v", master, err)
	}
	// An external zone the fixture does not own is still in the period.
	f.topology.removed = map[string]*rgwZoneRemoval{"b": {state: f.zoneStates()[1], detached: true}}
	if _, err := f.additionMaster(t.Context(), "b"); err == nil {
		t.Fatal("a zone name already in the committed period was accepted")
	}
	f.topology.removed = nil
	f.SourceZoneID = "renamed"
	if _, err := f.additionMaster(t.Context(), "d"); err == nil || !strings.Contains(err.Error(), "not attached and owned") {
		t.Fatalf("an unowned metadata master was accepted: %v", err)
	}
}

func TestRGWAddedZoneIsOwnedBeforeItsFirstContainer(t *testing.T) {
	f, _, _, _, _ := rgwRemovalFixture(t)
	state := f.registerAddedZone(ZoneConfig{Name: "d", Zonegroup: "eu"})
	if f.topology.additional["d"] != state || f.realm.zoneGroupName("d") != "eu" {
		t.Fatal("the added zone was not registered")
	}
	if !slices.ContainsFunc(f.Zones(), func(zone Zone) bool { return zone.Name == "d" && zone.ID == "" }) {
		t.Fatal("a partial zone must be visible through Zones")
	}
	empty := &Fixture{}
	empty.registerAddedZone(ZoneConfig{Name: "z", Zonegroup: "g"})
	if empty.realm.zoneGroupName("z") != "g" {
		t.Fatal("registration into an empty fixture lost the zonegroup")
	}
}

func TestRGWAddedZoneIdentityRecordsANewGroupMaster(t *testing.T) {
	cli := &rgwScriptCLI{replies: map[string]string{"zone get": `{"id":"d-id"}`, "zonegroup get": `{"id":"asia-id"}`}}
	f := newPhaseFixture(cli, cli)
	state := f.registerAddedZone(ZoneConfig{Name: "d", Zonegroup: "asia"})
	state.client = cli
	if err := f.recordAddedZoneIdentity(t.Context(), state, true); err != nil {
		t.Fatal(err)
	}
	if state.ID != "d-id" || f.topology.groupIDs["asia"] != "asia-id" || f.topology.groupMasters["asia"] != "d" {
		t.Fatalf("identity %q groups %v masters %v", state.ID, f.topology.groupIDs, f.topology.groupMasters)
	}
	member := f.registerAddedZone(ZoneConfig{Name: "e", Zonegroup: "us"})
	member.client = cli
	cli.ops = nil
	if err := f.recordAddedZoneIdentity(t.Context(), member, false); err != nil || slices.Contains(cli.ops, "zonegroup get") || f.topology.groupMasters["us"] != "a" {
		t.Fatalf("a member zone changed its group: %v %q", err, cli.ops)
	}
	cli.replies["zone get"] = `{}`
	if err := f.recordAddedZoneIdentity(t.Context(), member, false); err == nil {
		t.Fatal("an added zone without an ID was accepted")
	}
	cli.replies["zone get"], cli.replies["zonegroup get"] = `{"id":"d-id"}`, `{}`
	if err := f.recordAddedZoneIdentity(t.Context(), state, true); err == nil {
		t.Fatal("a new zonegroup without an ID was accepted")
	}
}

func TestRGWZoneRemovalRefusesAZoneThatBecameAMaster(t *testing.T) {
	f, _, _, _, _ := rgwRemovalFixture(t)
	states := f.zoneStates()
	period, err := decodeRGWTopologyPeriod([]byte(rgwTwoGroups))
	if err != nil {
		t.Fatal(err)
	}
	master := rgwPeriodMaster(period, states)
	removal, err := f.zoneRemoval(period, master, states, "b")
	if err != nil || removal.state.Name != "b" || f.topology.removed["b"] != removal {
		t.Fatalf("removal = %v, %v", removal, err)
	}
	again, err := f.zoneRemoval(period, master, states, "b")
	if err != nil || again != removal {
		t.Fatal("a recorded removal was not resumed")
	}
	promoted, err := decodeRGWTopologyPeriod([]byte(strings.Replace(rgwTwoGroups, `"master_zone":"a-id","endpoints"`, `"master_zone":"b-id","endpoints"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.zoneRemoval(promoted, master, states, "b"); err == nil || !strings.Contains(err.Error(), "zonegroup master") {
		t.Fatalf("a recorded removal of a promoted zonegroup master continued: %v", err)
	}
	// Once detached, only the exact graph without the zone is accepted.
	removal.detached = true
	if _, err := f.zoneRemoval(period, master, slices.DeleteFunc(slices.Clone(states), func(s *rgwZoneState) bool { return s.Name == "c" }), "b"); err == nil {
		t.Fatal("a detached removal accepted an unrelated graph change")
	}
}

func TestRGWDetachZoneDoesNotRepeatALostRemoval(t *testing.T) {
	f, cli, _, b, _ := rgwRemovalFixture(t)
	cli.removed = true // the zone left the group, but the response was lost
	states := f.zoneStates()
	if err := f.detachZone(t.Context(), states[0], states[1]); err != nil {
		t.Fatal(err)
	}
	if b.running || b.stops != 1 {
		t.Fatal("the leaving gateway was not fenced")
	}
	for _, args := range cli.calls {
		if strings.Contains(strings.Join(args, " "), "zonegroup remove") {
			t.Fatal("an already removed zone was removed again")
		}
	}
	if !cli.committed {
		t.Fatal("the period was not committed")
	}
	if err := f.detachZone(t.Context(), states[0], &rgwZoneState{}); err == nil || !strings.Contains(err.Error(), "partially initialized") {
		t.Fatalf("a partial zone was detached: %v", err)
	}
}

func TestRGWRunRequiresExactlyOneRealmOption(t *testing.T) {
	if _, err := Run(t.Context(), "image"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "requires WithConfig or") {
		t.Fatalf("Run without WithConfig or WithTopology: %v", err)
	}
	if _, err := Run(t.Context(), "image", WithConfig(Config{}), WithTopology(TopologyConfig{})); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "more than one WithConfig or") {
		t.Fatalf("Run with two realm options: %v", err)
	}
	if _, err := Run(t.Context(), "image", Option{}); err == nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("an empty Option was accepted: %v", err)
	}
	if err := (Option{}).Customize(nil); err != nil {
		t.Fatal("an Option must not customize a container")
	}
	groups := []ZonegroupConfig{{Name: "us", Zones: []ZoneConfig{{Name: "a"}}}}
	option := WithTopology(TopologyConfig{Zones: []ZoneConfig{{Name: "a"}}, Zonegroups: groups})
	groups[0].Zones[0].Name = "changed"
	if option.topology.Zonegroups[0].Zones[0].Name != "a" {
		t.Fatal("WithTopology kept the caller's zone slice")
	}
}

func TestRGWPeriodPullRequiresSystemCredentialsAndThePeerEndpoint(t *testing.T) {
	cli := &rgwScriptCLI{}
	f := newPhaseFixture(cli, cli)
	if err := f.PullSourcePeriod(t.Context()); err == nil {
		t.Fatal("a pull without the destination endpoint was accepted")
	}
	f.realm.sourceURL, f.realm.destinationURL = "http://a:7480", "http://b:7480"
	if err := f.PullSourcePeriod(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.PullDestinationPeriod(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"realm pull --url http://b:7480 --access-key ACCESS --secret SECRET",
		"realm pull --url http://a:7480 --access-key ACCESS --secret SECRET",
	}
	if !slices.Equal(cli.ops, want) {
		t.Fatalf("pulls: %q", cli.ops)
	}
	f.realm.system = systemKeys(f.realm.systemAccess(), "")
	if err := f.PullDestinationPeriod(t.Context()); err == nil {
		t.Fatal("a pull without system credentials was accepted")
	}
}

const rgwMetadataReady = `{"sync_status":{"info":{"status":"sync","num_shards":1},"markers":[{"key":0,"val":{"state":1}}]}}`

func TestRGWMetadataBootstrapWaitsOnlyForRunningSecondaries(t *testing.T) {
	master := &rgwScriptCLI{fail: map[string]bool{"metadata sync status --format json": true}}
	ready := &rgwScriptCLI{replies: map[string]string{"metadata sync status --format json": rgwMetadataReady}}
	stopped := &rgwScriptCLI{fail: map[string]bool{"metadata sync status --format json": true}}
	states := []*rgwZoneState{
		{Zone: Zone{Name: "a", ID: "a-id", Gateway: &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}}, client: master},
		{Zone: Zone{Name: "b", ID: "b-id", Gateway: &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}}, client: ready},
		{Zone: Zone{Name: "c", ID: "c-id", Gateway: &rgw.Gateway{Container: &rgwLifecycleContainer{}}}, client: stopped},
	}
	f := newPhaseFixture(master, ready)
	if err := f.realm.waitZoneMetadataBootstrap(t.Context(), states[0], states); err != nil {
		t.Fatal(err)
	}
	if len(master.ops) != 0 || len(stopped.ops) != 0 || len(ready.ops) != 1 {
		t.Fatalf("polled: master %d, running secondary %d, stopped secondary %d", len(master.ops), len(ready.ops), len(stopped.ops))
	}
	ready.replies["metadata sync status --format json"] = `{"sync_status":{"info":{"status":"building-full-sync-maps","num_shards":1}}}`
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := f.realm.waitZoneMetadataBootstrap(ctx, states[0], states); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "did not complete") {
		t.Fatalf("an unfinished bootstrap was accepted after cancellation: %v", err)
	}
}

func TestRGWZoneLinkInterruptionRequiresAnOwnedBridgeZone(t *testing.T) {
	probe := &clustertest.NativeCallCounter{}
	f := &Fixture{realm: rgwRealmAccess{sourceClient: probe, destinationClient: probe, config: realmSpec{SourceZone: "a", DestinationZone: "b"}}}
	if _, err := f.InterruptZoneLink(t.Context(), "a"); err == nil || !strings.Contains(err.Error(), "bridge") {
		t.Fatalf("a host-mode fixture interrupted a zone link: %v", err)
	}
	f.httpNetwork = &testcontainers.DockerNetwork{Name: "bridge"}
	if _, err := f.InterruptZoneLink(t.Context(), "z"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "zone z is not owned") {
		t.Fatalf("an unknown zone link was interrupted: %v", err)
	}
	// Zone a has no gateway yet, so it has no link either.
	if _, err := f.InterruptZoneLink(t.Context(), "a"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "zone a is not owned") {
		t.Fatalf("a zone without a gateway was interrupted: %v", err)
	}
	loss := fault.NetworkProfile{HelperImage: "netem-helper:test", Loss: 100}
	if _, err := f.ApplyZoneLinkProfile(t.Context(), "a", "b", loss); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "not both owned with a gateway") {
		t.Fatalf("zones without gateways were shaped: %v", err)
	}
	f.Source = &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}
	f.Destination = &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}
	f.realm.destinationURL = "http://b"
	if _, err := f.ApplyZoneLinkProfile(t.Context(), "a", "b", loss); err == nil || !strings.Contains(err.Error(), "port") {
		t.Fatalf("a peer endpoint without a port was accepted: %v", err)
	}
	f.closed = true
	f.Source = nil // Keep the test away from Docker if the closed check is lost.
	if _, err := f.InterruptZoneLink(t.Context(), "a"); err == nil || !strings.Contains(err.Error(), "live bridge") {
		t.Fatal("a terminated fixture interrupted a zone link")
	}
	if probe.Execs.Load() != 0 {
		t.Fatal("a refused zone link fault ran a native command")
	}
}

func TestRGWZoneAdminRunsOnlyInAnOwnedRunningZone(t *testing.T) {
	cli := &rgwScriptCLI{replies: map[string]string{"zone get": `{"id":"a-id"}`}}
	f := newPhaseFixture(cli, cli)
	if data, err := f.ZoneAdmin(t.Context(), "a", "zone", "get"); err != nil || string(data) != `{"id":"a-id"}` {
		t.Fatalf("owned zone: %q, %v", data, err)
	}
	if _, err := f.ZoneAdmin(t.Context(), "z", "zone", "get"); err == nil {
		t.Fatal("an unowned zone ran radosgw-admin")
	}
	f.closed = true
	if _, err := f.ZoneAdmin(t.Context(), "a", "zone", "get"); err == nil {
		t.Fatal("a terminated fixture ran radosgw-admin")
	}
	if len(cli.ops) != 1 {
		t.Fatalf("refused calls ran commands: %q", cli.ops)
	}
}

func TestRGWPeriodPullRefusesATerminatedFixture(t *testing.T) {
	cli := &rgwScriptCLI{}
	f := newPhaseFixture(cli, cli)
	f.realm.sourceURL, f.realm.destinationURL = "http://a:7480", "http://b:7480"
	if err := f.PullSourcePeriod(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.PullDestinationPeriod(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.closed = true
	for name, pull := range map[string]func(context.Context) error{"source": f.PullSourcePeriod, "destination": f.PullDestinationPeriod,
		"zone": func(ctx context.Context) error { return f.PullPeriod(ctx, "a", "b") }} {
		if err := pull(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("%s pull on a terminated fixture = %v", name, err)
		}
	}
	if len(cli.ops) != 2 {
		t.Fatalf("pulls = %q, want two before termination", cli.ops)
	}
}

func TestRGWZoneAdminRefusesScopeOverridesAndRedactsFailures(t *testing.T) {
	cli := &rgwScriptCLI{fail: map[string]bool{"user info --uid u": true}}
	f := newPhaseFixture(cli, cli)
	for _, args := range [][]string{nil, {"zone", "get", "--rgw-zone=foreign"}, {"zone", "get", "-c/tmp/other.conf"}, {"zone", "get", "bad\nargument"}} {
		if _, err := f.ZoneAdmin(t.Context(), "a", args...); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("ZoneAdmin %q = %v, want ErrInvalidRequest", args, err)
		}
	}
	if len(cli.ops) != 0 {
		t.Fatalf("refused arguments reached radosgw-admin: %q", cli.ops)
	}
	_, err := f.ZoneAdmin(t.Context(), "a", "user", "info", "--uid", "u")
	var failure *ceph.NativeFailure
	if !errors.As(err, &failure) || failure.ExitCode != 1 || strings.Contains(err.Error(), "injected failure") {
		t.Fatalf("native failure was not classified and redacted: %v", err)
	}
}

func TestRGWTopologyNormalizationRefusesAmbiguousLayouts(t *testing.T) {
	two := []ZoneConfig{{Name: "a"}, {Name: "b"}}
	for name, config := range map[string]TopologyConfig{
		"zones and zonegroups":     {Zones: two, Zonegroups: []ZonegroupConfig{{Name: "us", Zones: two}}},
		"master group without any": {Zones: two, MasterZonegroup: "us"},
		"invalid flat group":       {Zones: two, Zonegroup: "-us"},
		"conflicting flat group":   {Zones: []ZoneConfig{{Name: "a", Zonegroup: "eu"}, {Name: "b"}}, Zonegroup: "us"},
		"one zone":                 {Zones: two[:1]},
		"invalid zone":             {Zones: []ZoneConfig{{Name: "a"}, {Name: " b"}}},
		"duplicate zone":           {Zones: []ZoneConfig{{Name: "a"}, {Name: "a"}}},
		"unknown metadata master":  {Zones: two, MetadataMaster: "c"},
		"duplicate group":          {Zonegroups: []ZonegroupConfig{{Name: "us", Zones: two[:1]}, {Name: "us", Zones: two[1:]}}},
		"empty group":              {Zonegroups: []ZonegroupConfig{{Name: "us", Zones: two}, {Name: "eu"}}},
		"unknown group master":     {Zonegroups: []ZonegroupConfig{{Name: "us", MasterZone: "c", Zones: two}}},
		"zone in another group":    {Zonegroups: []ZonegroupConfig{{Name: "us", Zones: []ZoneConfig{{Name: "a", Zonegroup: "eu"}, {Name: "b"}}}}},
		"unknown master group":     {Zonegroups: []ZonegroupConfig{{Name: "us", Zones: two}}, MasterZonegroup: "eu"},
	} {
		if _, err := normalizeRGWTopology(config); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	zones, err := normalizeRGWTopology(TopologyConfig{Zones: []ZoneConfig{{Name: "a"}, {Name: "b"}, {Name: "c"}}, MetadataMaster: "c"})
	if err != nil || zones[0].Name != "c" || zones[1].Name != "a" || zones[2].Name != "b" || zones[0].Zonegroup != "us-east-1" {
		t.Fatalf("flat master ordering: %+v, %v", zones, err)
	}
}

func TestRGWPipeFilterSortsTagsAndRefusesUnrepresentableOnes(t *testing.T) {
	args, filter, err := syncPipeFilter(SyncPipeConfig{Prefix: "logs/", Tags: []SyncObjectTag{{Key: "b", Value: "2"}, {Key: "a", Value: "1"}}})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"--prefix", "logs/", "--tags-add", "a=1,b=2"}; !slices.Equal(args, want) {
		t.Fatalf("args %q, want %q", args, want)
	}
	tags := filter["tags"].([]any)
	if filter["prefix"] != "logs/" || len(tags) != 2 || tags[0].(map[string]any)["key"] != "a" {
		t.Fatalf("filter %v", filter)
	}
	if args, filter, err := syncPipeFilter(SyncPipeConfig{}); err != nil || len(args) != 0 || len(filter["tags"].([]any)) != 0 || filter["prefix"] != nil {
		t.Fatalf("an empty filter: %q %v %v", args, filter, err)
	}
	if _, _, err := syncPipeFilter(SyncPipeConfig{Tags: []SyncObjectTag{{Key: "a", Value: "1"}, {Key: "a", Value: "1"}}}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a repeated tag pair was accepted: %v", err)
	}
}

func TestRGWDestinationClassRequiresConcreteOwnedPlacements(t *testing.T) {
	f, _, _, _ := newRGWSyncTestFixture()
	g := &SyncGroup{owner: f, scope: SyncPolicyScope{Zonegroup: "group"}}
	info := &rgwBucketInstance{PlacementRule: nativeString{value: "tiered/COLD", set: true}}
	placements := map[string]*placement.Placement{"destination": {}}
	for name, tc := range map[string]struct {
		config SyncPipeConfig
		info   *rgwBucketInstance
	}{
		"no bucket":         {SyncPipeConfig{DestinationZones: []string{"destination"}, DestinationPlacements: placements}, nil},
		"count mismatch":    {SyncPipeConfig{DestinationZones: []string{"destination", "source"}, DestinationPlacements: placements}, info},
		"wildcard zone":     {SyncPipeConfig{DestinationZones: []string{"*"}, DestinationPlacements: map[string]*placement.Placement{"*": {}}}, info},
		"no placement rule": {SyncPipeConfig{DestinationZones: []string{"destination"}, DestinationPlacements: placements}, &rgwBucketInstance{}},
		"unattached zone":   {SyncPipeConfig{DestinationZones: []string{"elsewhere"}, DestinationPlacements: map[string]*placement.Placement{"elsewhere": {}}}, info},
		"unowned placement": {SyncPipeConfig{DestinationZones: []string{"destination"}, DestinationPlacements: placements}, info},
	} {
		if err := g.destinationClass(t.Context(), tc.config, tc.info); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestRGWBucketInstanceMatchesOnlyItsExactNativeIdentity(t *testing.T) {
	g := &SyncGroup{scope: SyncPolicyScope{Bucket: "input", Tenant: ""}, bucketID: "id-1", groupID: "group-id"}
	const doc = `{"key":"bucket.instance:input:id-1","data":{"bucket_info":{"bucket":{"name":"input","tenant":"","bucket_id":"id-1"},"zonegroup":"group-id","owner":"alice","placement_rule":"tiered/COLD","native_extra":{"kept":true},"sync_policy":{"groups":[{"id":"g1","status":"enabled","native_unknown":[1,2]}]}}}}`
	instance, matched, err := decodeBucketInstance([]byte(doc), "input:id-1", g)
	if err != nil || !matched {
		t.Fatalf("exact instance: matched %v, %v", matched, err)
	}
	if !instance.Owner.is("alice") || instance.PlacementRule.value != "tiered/COLD" {
		t.Fatalf("typed fields: %+v", instance)
	}
	// The policy is the exact native document, unknown members included, so
	// a later readback or write-back compares the whole group.
	group := syncNativeGroup(instance.policy, "g1")
	if group == nil || group["native_unknown"] == nil || group["status"] != "enabled" {
		t.Fatalf("policy lost native members: %v", instance.policy)
	}
	for name, edit := range map[string]func(string) string{
		"other key": func(s string) string {
			return strings.Replace(s, `"key":"bucket.instance:input:id-1"`, `"key":"bucket.instance:input:id-2"`, 1)
		},
		"missing tenant":     func(s string) string { return strings.Replace(s, `"tenant":"",`, ``, 1) },
		"null tenant":        func(s string) string { return strings.Replace(s, `"tenant":""`, `"tenant":null`, 1) },
		"numeric instance":   func(s string) string { return strings.Replace(s, `"bucket_id":"id-1"`, `"bucket_id":1`, 1) },
		"other zonegroup":    func(s string) string { return strings.Replace(s, `"zonegroup":"group-id"`, `"zonegroup":"other"`, 1) },
		"bucket_info string": func(string) string { return `{"key":"bucket.instance:input:id-1","data":{"bucket_info":"input"}}` },
		"no bucket_info":     func(string) string { return `{"key":"bucket.instance:input:id-1","data":{}}` },
		"data not an object": func(string) string { return `{"key":"bucket.instance:input:id-1","data":[]}` },
		// A later null for a repeated key wins, as in the native map; an
		// earlier valid value must not survive it.
		"repeated tenant then null": func(s string) string { return strings.Replace(s, `"tenant":""`, `"tenant":"","tenant":null`, 1) },
		// Only the exact native key names the bucket; a case alias is ignored.
		"case alias name": func(s string) string { return strings.Replace(s, `"name":"input"`, `"name":"other","NAME":"input"`, 1) },
		"case alias key": func(s string) string {
			return strings.Replace(s, `"key":"bucket.instance:input:id-1"`, `"key":"x","KEY":"bucket.instance:input:id-1"`, 1)
		},
	} {
		if _, matched, err := decodeBucketInstance([]byte(edit(doc)), "input:id-1", g); matched || err != nil {
			t.Errorf("%s: matched %v, err %v", name, matched, err)
		}
	}
	// A non-string owner leaves the member unset instead of failing the
	// document; a principal comparison with it then fails.
	odd, matched, err := decodeBucketInstance([]byte(strings.Replace(doc, `"owner":"alice"`, `"owner":{"id":"alice"}`, 1)), "input:id-1", g)
	if err != nil || !matched || odd.Owner.set || odd.Owner.is("") {
		t.Fatalf("object owner: %+v, %v, %v", odd, matched, err)
	}
	for name, edit := range map[string]string{
		"repeated owner then null": `"owner":"alice","owner":null`,
		"case alias owner":         `"owner":"mallory","OWNER":"alice"`,
	} {
		odd, matched, err := decodeBucketInstance([]byte(strings.Replace(doc, `"owner":"alice"`, edit, 1)), "input:id-1", g)
		if err != nil || !matched || odd.Owner.is("alice") {
			t.Errorf("%s: owner %+v, matched %v, err %v", name, odd.Owner, matched, err)
		}
	}
	if _, _, err := decodeBucketInstance([]byte(strings.Replace(doc, `"groups":[`, `"groups":{"x":[`, 1)+"}"), "input:id-1", g); err == nil {
		t.Fatal("a malformed instance document was accepted")
	}
	if _, matched, err := decodeBucketInstance([]byte(strings.Replace(doc, `"sync_policy":{"groups":[`, `"sync_policy":{"groups":7,"x":[`, 1)), "input:id-1", g); !matched || err == nil {
		t.Fatalf("a malformed policy was accepted: matched %v, %v", matched, err)
	}
	if _, _, err := decodeBucketInstance([]byte(doc+"{}"), "input:id-1", g); err == nil {
		t.Fatal("trailing native output was accepted")
	}
}

// TestRGWFixtureFormatsOnlyItsRealm formats a fixture with known system keys
// and S3 keys, as a pointer and as a value: neither prints a key. A value
// does not reach the pointer-receiver Format, so it is the keys' place
// behind pointers that keeps them out. The value is taken through reflect so
// that the test does not copy the fixture's mutex in source.
func TestRGWFixtureFormatsOnlyItsRealm(t *testing.T) {
	f := newPhaseFixture(&rgwScriptCLI{}, &rgwScriptCLI{})
	f.realm.system = systemKeys("SYSTEMACCESSKEY", "SYSTEMSECRETKEY")
	f.Source = &rgw.Gateway{AccessKey: "S3ACCESSKEY", SecretKey: "S3SECRETKEY"}
	f.topology.additional = map[string]*rgwZoneState{"c": {Zone: Zone{Name: "c", Gateway: &rgw.Gateway{AccessKey: "S3ACCESSKEY", SecretKey: "S3SECRETKEY"}}}}
	value := reflect.ValueOf(f).Elem().Interface()
	for name, text := range map[string]string{
		"pointer": fmt.Sprintf("%v %+v %#v %s %d", f, f, f, f, f),
		"value":   fmt.Sprintf("%v %+v %#v %s %d", value, value, value, value, value),
	} {
		for _, key := range []string{"SYSTEMACCESSKEY", "SYSTEMSECRETKEY", "S3ACCESSKEY", "S3SECRETKEY"} {
			if strings.Contains(text, key) {
				t.Errorf("formatting the fixture as a %s prints %s: %s", name, key, text)
			}
		}
	}
	if text := fmt.Sprint(f); text != "RGW multisite fixture realm" {
		t.Fatalf("formatted fixture: %s", text)
	}
	var none *Fixture
	if got := fmt.Sprint(none); got != "RGW multisite fixture <nil>" {
		t.Fatalf("nil fixture: %s", got)
	}
}

// TestRGWPullPeriodReachesEveryZoneOnThePairsPath pulls the period into the
// third zone of a topology, from each other zone, and checks that the pair's
// named forms run the same command for their zones.
func TestRGWPullPeriodReachesEveryZoneOnThePairsPath(t *testing.T) {
	source, destination, third := &rgwScriptCLI{}, &rgwScriptCLI{}, &rgwScriptCLI{}
	f := newPhaseFixture(source, destination)
	f.realm.sourceURL, f.realm.destinationURL = "http://a:7480", "http://b:7480"
	f.topology.additional = map[string]*rgwZoneState{"c": {Zone: Zone{Name: "c", Zonegroup: "us", PeerEndpoint: "http://c:7480"}, client: third}}
	for _, from := range []string{"a", "b"} {
		if err := f.PullPeriod(t.Context(), "c", from); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"realm pull --url http://a:7480 --access-key ACCESS --secret SECRET", "realm pull --url http://b:7480 --access-key ACCESS --secret SECRET"}
	if !slices.Equal(third.ops, want) || len(source.ops)+len(destination.ops) != 0 {
		t.Fatalf("third zone pulls %q, pair %q %q", third.ops, source.ops, destination.ops)
	}
	if err := f.PullPeriod(t.Context(), "a", "c"); err != nil {
		t.Fatal(err)
	}
	if err := f.PullSourcePeriod(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.PullPeriod(t.Context(), "b", "a"); err != nil {
		t.Fatal(err)
	}
	if err := f.PullDestinationPeriod(t.Context()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"realm pull --url http://c:7480 --access-key ACCESS --secret SECRET", "realm pull --url http://b:7480 --access-key ACCESS --secret SECRET"}; !slices.Equal(source.ops, want) {
		t.Fatalf("source pulls %q, want %q", source.ops, want)
	}
	if want := []string{"realm pull --url http://a:7480 --access-key ACCESS --secret SECRET", "realm pull --url http://a:7480 --access-key ACCESS --secret SECRET"}; !slices.Equal(destination.ops, want) {
		t.Fatalf("destination pulls %q, want %q", destination.ops, want)
	}
	for name, pair := range map[string][2]string{"same zone": {"c", "c"}, "unknown zone": {"c", "d"}, "unknown target": {"d", "a"}} {
		if err := f.PullPeriod(t.Context(), pair[0], pair[1]); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(third.ops) != 2 {
		t.Fatalf("refused pulls ran commands: %q", third.ops)
	}
}

func TestRGWJoinRequiresPulledRealmIDBeforeCreatingResources(t *testing.T) {
	for _, fail := range []bool{false, true} {
		cli := &rgwScriptCLI{fail: map[string]bool{"realm get": fail}, replies: map[string]string{"realm get": "{}"}}
		f := newPhaseFixture(cli, cli)
		err := f.realm.joinZone(t.Context(), zoneJoin{client: cli, zone: "b", masterURL: "http://a:7480", endpoint: "http://b:7480", newGroup: "eu"})
		if err == nil || len(cli.ops) != 3 || cli.ops[2] != "realm get" {
			t.Fatalf("join without realm ID: commands %q, error %v", cli.ops, err)
		}
	}
}

// A refused Run returns a nil fixture, and callers defer its Terminate.
func TestNilFixtureCallsDoNotPanic(t *testing.T) {
	var f *Fixture
	if err := f.Terminate(t.Context()); err != nil {
		t.Errorf("Terminate = %v", err)
	}
	for name, call := range map[string]func() error{
		"PullPeriod":            func() error { return f.PullPeriod(t.Context(), "b", "a") },
		"PullSourcePeriod":      func() error { return f.PullSourcePeriod(t.Context()) },
		"PullDestinationPeriod": func() error { return f.PullDestinationPeriod(t.Context()) },
		"ReplaceGateway": func() error {
			_, err := f.ReplaceGateway(t.Context(), "image", "a")
			return err
		},
		"ZoneAdmin": func() error {
			_, err := f.ZoneAdmin(t.Context(), "a", "zone", "get")
			return err
		},
	} {
		if err := call(); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s = %v", name, err)
		}
	}
	if zones, groups := f.Zones(), f.Zonegroups(); zones != nil || groups != nil {
		t.Errorf("Zones = %v, Zonegroups = %v", zones, groups)
	}
}
