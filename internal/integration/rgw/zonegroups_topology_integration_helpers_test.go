package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
	"github.com/testcontainers/testcontainers-go"
)

func rgwTopologyClusters(t *testing.T, ctx context.Context, count int, host bool) (string, string, []*ceph.Container) {
	t.Helper()
	rgwGateway := harness.RGWImage(t)
	control, options := harness.IntegrationImages(t)
	return control, rgwGateway, startTopologyClusters(t, ctx, control, options, count, host)
}

func startTopologyClusters(t *testing.T, ctx context.Context, control string, options []testcontainers.ContainerCustomizer, count int, host bool) []*ceph.Container {
	t.Helper()
	options = append(options, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	clusters := make([]*ceph.Container, count)
	identities := make(map[string]bool)
	for i := range clusters {
		cluster, err := ceph.Run(ctx, control, options...)
		if cluster != nil {
			testcontainers.CleanupContainer(t, cluster)
		}
		if err != nil {
			t.Fatal(err)
		}
		clusters[i] = cluster
		status, err := harness.ObserveCluster(cluster).Status(ctx)
		if err != nil || status.FSID == "" || identities[status.FSID] {
			t.Fatalf("independent storage cluster missing: %+v %v", status, err)
		}
		identities[status.FSID] = true
	}
	return clusters
}

func rgwTopologyCleanup(t *testing.T, fixture *multisite.Fixture) {
	t.Helper()
	if fixture == nil {
		return
	}
	t.Cleanup(func() {
		if t.Failed() {
			for _, zone := range fixture.Zones() {
				logCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				for _, args := range [][]string{{"period", "get"}, {"metadata", "sync", "status", "--format", "json"}} {
					output, err := fixture.ZoneAdmin(logCtx, zone.Name, args...)
					t.Logf("RGW zone=%s native=%v error=%v output=%s", zone.Name, args, err, output)
				}
				if zone.Gateway != nil {
					harness.MultiClusterLogContainer(t, logCtx, zone.Gateway.Container)
				}
				cancel()
			}
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := fixture.Terminate(cleanupCtx); err != nil {
			t.Errorf("cleanup RGW topology: %v", err)
		}
	})
}

func rgwTopologyS3(t *testing.T, ctx context.Context, zone multisite.Zone) harness.S3HTTPClient {
	t.Helper()
	endpoint, err := zone.Gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return harness.S3HTTPClient{Endpoint: endpoint, AccessKey: zone.Gateway.AccessKey, SecretKey: zone.Gateway.SecretKey, Region: zone.Gateway.Region, HTTP: &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func rgwAssertZonegroupPeriod(t *testing.T, ctx context.Context, fixture *multisite.Fixture, host bool) {
	t.Helper()
	expected := fixture.Zonegroups()
	for _, local := range fixture.Zones() {
		data, err := fixture.ZoneAdmin(ctx, local.Name, "period", "get", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var period struct {
			RealmID         string `json:"realm_id"`
			MasterZonegroup string `json:"master_zonegroup"`
			PeriodMap       struct {
				Zonegroups []struct {
					Name, ID   string
					MasterZone string   `json:"master_zone"`
					Endpoints  []string `json:"endpoints"`
					Zones      []struct {
						Name, ID  string
						Endpoints []string `json:"endpoints"`
					} `json:"zones"`
				} `json:"zonegroups"`
			} `json:"period_map"`
		}
		if err := json.Unmarshal(data, &period); err != nil || period.RealmID != fixture.RealmID || len(period.PeriodMap.Zonegroups) != len(expected) {
			t.Fatalf("native multi-region realm/group mismatch in %s: %v %s", local.Name, err, data)
		}
		for _, want := range expected {
			found := false
			for _, group := range period.PeriodMap.Zonegroups {
				if group.Name != want.Name {
					continue
				}
				found = true
				if group.ID != want.ID || len(group.Zones) != len(want.Zones) {
					t.Fatalf("native group identity/membership differs: %s", want.Name)
				}
				for _, zone := range want.Zones {
					endpoint := rgwAdvertisedEndpoint(t, ctx, zone, host)
					if zone.Name == want.MasterZone && (group.MasterZone != zone.ID || !rgwPeriodHasEndpoint(group.Endpoints, zone.PeerEndpoint, endpoint)) {
						t.Fatal("native local group master/endpoint differs")
					}
					if !slices.ContainsFunc(group.Zones, func(actual struct {
						Name, ID  string
						Endpoints []string `json:"endpoints"`
					}) bool {
						return actual.Name == zone.Name && actual.ID == zone.ID && rgwPeriodHasEndpoint(actual.Endpoints, zone.PeerEndpoint, endpoint)
					}) {
						t.Fatalf("native period omitted zone %s", zone.Name)
					}
				}
			}
			if !found {
				t.Fatalf("native period omitted group %s", want.Name)
			}
		}
	}
}

func testRGWInitialZonegroupsTopology(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	_, rgwGateway, clusters := rgwTopologyClusters(t, ctx, 2, host)
	fixture, err := multisite.Run(ctx, rgwGateway, multisite.WithTopologyConfig(multisite.TopologyConfig{MasterZonegroup: "us", Zonegroups: []multisite.ZonegroupConfig{
		{Name: "eu", MasterZone: "c", Zones: []multisite.ZoneConfig{{Name: "c", Cluster: clusters[1]}}},
		{Name: "us", MasterZone: "a", Zones: []multisite.ZoneConfig{{Name: "a", Cluster: clusters[0]}}},
	}}))
	rgwTopologyCleanup(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, host)
	zones := fixture.Zones()
	if len(zones) != 2 || zones[0].Name != "a" || fixture.Source != zones[0].Gateway || zones[0].Zonegroup != "us" || zones[1].Zonegroup != "eu" {
		t.Fatalf("named realm/local masters were lost: %+v", zones)
	}
	for _, zone := range zones {
		if err := fixture.RemoveZone(ctx, zone.Name); err == nil {
			t.Fatalf("last/master zone removed: %s", zone.Name)
		}
	}
	// A realm-wide placement update must retain the other region on Quincy.
	for _, name := range []string{"tc-region-index", "tc-region-extra", "tc-region-data"} {
		if _, err := clusters[0].CreatePool(ctx, ceph.PoolConfig{Name: name, PGNum: 1, Application: "rgw"}); err != nil {
			t.Fatal(err)
		}
	}
	target, err := placement.Create(ctx, fixture.Source, placement.Config{
		Name: "tc-regional", IndexPool: "tc-region-index", DataExtraPool: "tc-region-extra",
		StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: "tc-region-data"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Apply(ctx, fixture.Source); err != nil {
		t.Fatal(err)
	}
	if err := fixture.PullPeriod(ctx, "c", "a"); err != nil {
		t.Fatal(err)
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, host)
	t.Log("initial two-region realm: named master zonegroup declared last, one local master per independent storage cluster, exact periods and removal guards passed")
}

// rgwTopologyPlacement creates, without applying it, a placement with pools of
// its own on the metadata master.
func rgwTopologyPlacement(t *testing.T, ctx context.Context, cluster *ceph.Container, master *rgw.Gateway, name string) *placement.Placement {
	t.Helper()
	for _, pool := range []string{name + "-index", name + "-extra", name + "-data"} {
		if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 1, Application: "rgw"}); err != nil {
			t.Fatal(err)
		}
	}
	target, err := placement.Create(ctx, master, placement.Config{
		Name: name, IndexPool: name + "-index", DataExtraPool: name + "-extra",
		StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: name + "-data"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return target
}

// rgwLoadPlacementPeriod restarts every gateway on the period that
// Placement.Apply committed, the metadata master "a" first. Apply returns while
// the gateways still reload that period in place, and another commit then
// reaches a secondary within milliseconds of the start of its metadata sync. A
// gateway that reloads at that moment can die with SIGSEGV (seen with Squid
// 19.2.8 and Tentacle 20.2.6).
func rgwLoadPlacementPeriod(t *testing.T, ctx context.Context, fixture *multisite.Fixture) {
	t.Helper()
	zones := fixture.Zones()
	if zones[0].Name != "a" {
		t.Fatalf("first zone is %s, not the metadata master", zones[0].Name)
	}
	for _, zone := range zones {
		if zone.Name != "a" {
			if err := fixture.PullPeriod(ctx, zone.Name, "a"); err != nil {
				t.Fatal(err)
			}
		}
		// The restart would revive a gateway that had crashed and hide it.
		state, err := zone.Gateway.State(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !state.Running {
			t.Fatalf("gateway of zone %s stopped before its planned restart: status=%s exit=%d oom=%t finished=%s", zone.Name, state.Status, state.ExitCode, state.OOMKilled, state.FinishedAt)
		}
		client := rgwTopologyS3(t, ctx, zone)
		restartRGWScenarioGateway(t, ctx, zone.Gateway, &client)
	}
}

// rgwPublishAfterAddition publishes a new placement and a new sync group right
// after an addition of the given kind. Either publication would itself leave a
// current staging period for the other, so the staging period that the addition
// left on the master "a" is compared with the committed one first.
func rgwPublishAfterAddition(t *testing.T, ctx context.Context, fixture *multisite.Fixture, cluster *ceph.Container, kind string) {
	t.Helper()
	zonegroups := func(args ...string) any {
		t.Helper()
		data, err := fixture.ZoneAdmin(ctx, "a", append([]string{"period", "get"}, args...)...)
		if err != nil {
			t.Fatal(err)
		}
		var period struct {
			PeriodMap struct {
				Zonegroups []any `json:"zonegroups"`
			} `json:"period_map"`
		}
		if err := json.Unmarshal(data, &period); err != nil || len(period.PeriodMap.Zonegroups) == 0 {
			t.Fatalf("native period has no zonegroups: %v %s", err, data)
		}
		return period.PeriodMap.Zonegroups
	}
	if committed, staging := zonegroups(), zonegroups("--period", fixture.RealmID+":staging", "--epoch", "1"); !reflect.DeepEqual(staging, committed) {
		t.Fatalf("staging period after the %s addition differs from the committed one:\n%v\n%v", kind, staging, committed)
	}
	target := rgwTopologyPlacement(t, ctx, cluster, fixture.Source, "tc-added-"+kind)
	if err := target.Apply(ctx, fixture.Source); err != nil {
		t.Fatalf("placement after the %s addition: %v", kind, err)
	}
	rgwLoadPlacementPeriod(t, ctx, fixture)
	group, err := fixture.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "tc-added-" + kind, Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Apply(ctx); err != nil {
		t.Fatalf("sync group after the %s addition: %v", kind, err)
	}
}

func testRGWZonegroupsAndRemovalTopology(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 24*time.Minute)
	defer cancel()
	_, rgwGateway, clusters := rgwTopologyClusters(t, ctx, 4, host)
	fixture, err := multisite.Run(ctx, rgwGateway, multisite.WithTopologyConfig(multisite.TopologyConfig{Zonegroup: "us", MetadataMaster: "a", Zones: []multisite.ZoneConfig{{Name: "a", Cluster: clusters[0]}, {Name: "b", Cluster: clusters[1]}}}))
	rgwTopologyCleanup(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	// The removal would publish a placement that was only created.
	target := rgwTopologyPlacement(t, ctx, clusters[0], fixture.Source, "tc-removal")
	if err := fixture.RemoveZone(ctx, "b"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("zone removal with an unapplied placement: %v", err)
	}
	if state, err := fixture.Destination.State(ctx); err != nil || !state.Running {
		t.Fatalf("refused removal stopped the leaving gateway: %+v %v", state, err)
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, host)
	if err := target.Apply(ctx, fixture.Source); err != nil {
		t.Fatal(err)
	}
	if err := fixture.PullPeriod(ctx, "b", "a"); err != nil {
		t.Fatal(err)
	}
	group, err := fixture.AddZonegroup(ctx, rgwGateway, multisite.ZonegroupConfig{Name: "eu", MasterZone: "c", Zones: []multisite.ZoneConfig{{Name: "c", Cluster: clusters[2]}}})
	if err != nil {
		t.Fatal(err)
	}
	if group.ID == "" || len(group.Zones) != 1 || group.Zones[0].Zonegroup != "eu" {
		t.Fatalf("new local-master region missing: %+v", group)
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, host)
	zones := fixture.Zones()
	clients := make(map[string]harness.S3HTTPClient)
	for _, zone := range zones {
		clients[zone.Name] = rgwTopologyS3(t, ctx, zone)
	}
	const bucket = "/tc-zonegroup-us"
	createMultisiteBucket(t, ctx, fixture, clients["a"], bucket, []byte(`<CreateBucketConfiguration><LocationConstraint>us</LocationConstraint></CreateBucketConfiguration>`))
	seed := bytes.Repeat([]byte("owned region storage survives zone detachment\n"), 40)
	clients["a"].Request(t, ctx, http.MethodPut, bucket+"/retained", seed, http.StatusOK)
	waitMultisiteObject(t, ctx, clients["b"], bucket+"/retained", http.StatusOK, seed)
	// The other zonegroup shares bucket metadata and redirects requests to
	// its owner. It is not expected to hold a replicated copy of object data.
	waitMultisiteObject(t, ctx, clients["c"], bucket+"/retained", http.StatusMovedPermanently, nil)
	const euBucket = "/tc-zonegroup-eu"
	clients["c"].Request(t, ctx, http.MethodPut, euBucket, []byte(`<CreateBucketConfiguration><LocationConstraint>eu</LocationConstraint></CreateBucketConfiguration>`), http.StatusOK)
	euData := []byte("data is local to the eu region")
	clients["c"].Request(t, ctx, http.MethodPut, euBucket+"/eu", euData, http.StatusOK)
	waitMultisiteObject(t, ctx, clients["a"], euBucket+"/eu", http.StatusMovedPermanently, nil)
	zoneData, err := fixture.ZoneAdmin(ctx, "b", "zone", "get")
	if err != nil {
		t.Fatal(err)
	}
	var native struct {
		PlacementPools []struct {
			Val struct {
				StorageClasses map[string]struct {
					DataPool string `json:"data_pool"`
				} `json:"storage_classes"`
				DataPool string `json:"data_pool"`
			} `json:"val"`
		} `json:"placement_pools"`
	}
	if err := json.Unmarshal(zoneData, &native); err != nil || len(native.PlacementPools) == 0 {
		t.Fatalf("native zone data pools missing: %v %s", err, zoneData)
	}
	pool := native.PlacementPools[0].Val.DataPool
	if pool == "" {
		pool = native.PlacementPools[0].Val.StorageClasses["STANDARD"].DataPool
	}
	if pool == "" {
		t.Fatal("native zone data pool missing")
	}
	objectNames := strings.Fields(string(harness.MultiClusterExecOutput(t, ctx, harness.ToolkitContainer(t, clusters[1]), "rados", "-p", pool, "ls")))
	key := ""
	for _, name := range objectNames {
		if strings.Contains(name, "retained") {
			key = name
			break
		}
	}
	if key == "" {
		t.Fatalf("native replicated object missing: %v", objectNames)
	}
	before := harness.MultiClusterExecOutput(t, ctx, harness.ToolkitContainer(t, clusters[1]), "rados", "-p", pool, "get", key, "-")
	if !bytes.Equal(before, seed) {
		t.Fatal("native stored payload differs from S3 data")
	}
	// The joining zone commits the period of an addition. New changes made on
	// the master must still publish after it.
	rgwPublishAfterAddition(t, ctx, fixture, clusters[0], "zonegroup")
	if _, err := fixture.AddZone(ctx, rgwGateway, multisite.ZoneConfig{Name: "d", Zonegroup: "eu", Cluster: clusters[3]}); err != nil {
		t.Fatal(err)
	}
	rgwPublishAfterAddition(t, ctx, fixture, clusters[0], "zone")
	rgwAssertZonegroupPeriod(t, ctx, fixture, host)
	for _, name := range []string{"a", "c", "foreign"} {
		if err := fixture.RemoveZone(ctx, name); err == nil {
			t.Fatalf("unsafe region/master removal accepted: %s", name)
		}
	}
	if err := fixture.RemoveZone(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if err := fixture.RemoveZone(ctx, "b"); err != nil {
		t.Fatalf("completed zone detach not idempotent: %v", err)
	}
	if len(fixture.Zones()) != 3 || len(clusteraccess.Gateways(t, clusters[1])) != 0 {
		t.Fatal("leaving zone/gateway remained attached")
	}
	if _, err := fixture.ZoneAdmin(ctx, "b", "period", "get"); err == nil {
		t.Fatal("detached CLI still accessible")
	}
	if _, err := fixture.AddZone(ctx, rgwGateway, multisite.ZoneConfig{Name: "b", Cluster: clusters[1]}); err == nil {
		t.Fatal("detached storage adopted as fresh")
	}
	rgwAssertZonegroupPeriod(t, ctx, fixture, host)
	after := harness.MultiClusterExecOutput(t, ctx, harness.ToolkitContainer(t, clusters[1]), "rados", "-p", pool, "get", key, "-")
	if !bytes.Equal(after, before) {
		t.Fatal("zone detachment removed or changed retained native object data")
	}
	for _, zone := range fixture.Zones() {
		clients[zone.Name] = rgwTopologyS3(t, ctx, zone)
	}
	if got := clients["a"].Request(t, ctx, http.MethodGet, bucket+"/retained", nil, http.StatusOK); !bytes.Equal(got, seed) {
		t.Fatal("remaining us group data changed")
	}
	if got := clients["c"].Request(t, ctx, http.MethodGet, euBucket+"/eu", nil, http.StatusOK); !bytes.Equal(got, euData) {
		t.Fatal("eu group data changed")
	}
	for _, cluster := range clusters {
		if _, err := harness.ObserveCluster(cluster).Status(ctx); err != nil {
			t.Fatalf("fixture mutation terminated storage cluster: %v", err)
		}
	}
	t.Log("one realm/two zonegroups on four independent clusters: dynamic group and zone creation, placement and sync policy publication after each, local region data replication/redirect, master guards, non-master detach, exact period propagation, idempotent cleanup and retained native object bytes passed")
}
