package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
)

// This is a quiescent planned metadata-master change. It fences the current
// gateway, verifies metadata catch-up, and explicitly recovers the old site
// with a period pull before performing the same sequence for failback.
func TestMultiClusterRGWMetadataMasterFailover(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	link, sourceS3, destinationS3 := newRGWScenario(t, ctx, "tc-metadata-failover")
	sourceAdmin, destinationAdmin := rgwZoneAdmin(link, "source"), rgwZoneAdmin(link, "destination")
	peers := make(map[string]string)
	for _, zone := range link.Zones() {
		peers[zone.ID] = zone.PeerEndpoint
	}
	const originalBucket = "/tc-before-master-change"
	diagnosticBucket := originalBucket
	t.Cleanup(func() {
		if t.Failed() {
			logMultisiteReplicationState(t, link, diagnosticBucket)
		}
	})
	payload := bytes.Repeat([]byte("RGW planned metadata master transition\n"), 512)
	sourceS3.Request(t, ctx, http.MethodPut, originalBucket, nil, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, originalBucket+"/object", payload, http.StatusOK)
	waitMultisiteObject(t, ctx, destinationS3, originalBucket+"/object", http.StatusOK, payload)
	waitRGWMetadataCaughtUp(t, ctx, destinationAdmin)
	fenceRGWScenarioGateway(t, ctx, link.Source)

	for _, command := range [][]string{
		{"zone", "modify", "--master", "--default"},
		{"zonegroup", "modify", "--master", "--endpoints", peers[link.DestinationZoneID]},
		// Stage and commit separately. On Ceph 20.2.4 the combined command
		// initializes its driver from the already modified local zonegroup,
		// so its native promotion check can see an empty master sync status.
		// A separate commit reads sync state using the old current period.
		{"period", "update"},
		{"period", "commit"},
	} {
		rgwScenarioAdmin(t, ctx, destinationAdmin, command...)
	}
	restartRGWScenarioGateway(t, ctx, link.Destination, &destinationS3)
	assertRGWMetadataMaster(t, ctx, destinationAdmin, link.DestinationZoneID)
	promotedUser := rgwScenarioUser(t, ctx, destinationAdmin, "tc-promoted-user", destinationS3)
	const promotedBucket = "/tc-created-after-promotion"
	promotedUser.Request(t, ctx, http.MethodPut, promotedBucket, nil, http.StatusOK)
	// Quincy can advance the data log past a missing bucket instance while
	// metadata is still syncing. Exercise outage writes in the known bucket
	// and wait for metadata before the first write to each new bucket.
	destinationS3.Request(t, ctx, http.MethodPut, originalBucket+"/during-outage", payload, http.StatusOK)
	t.Log("with the source fenced, the promoted destination created a user and bucket and wrote to the original bucket")

	if err := link.PullSourcePeriod(ctx); err != nil {
		t.Fatal(err)
	}
	restartRGWScenarioGateway(t, ctx, link.Source, &sourceS3)
	assertRGWMetadataMaster(t, ctx, sourceAdmin, link.DestinationZoneID)
	waitRGWMetadataCaughtUp(t, ctx, sourceAdmin)
	waitMultisiteObject(t, ctx, sourceS3, originalBucket+"/during-outage", http.StatusOK, payload)
	diagnosticBucket = promotedBucket
	promotedUser.Request(t, ctx, http.MethodPut, promotedBucket+"/object", payload, http.StatusOK)
	if got := promotedUser.Request(t, ctx, http.MethodGet, promotedBucket+"/object", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("promoted metadata master changed its fresh user's payload")
	}
	recoveredSourceUser := promotedUser
	recoveredSourceUser.Endpoint = sourceS3.Endpoint
	waitMultisiteObject(t, ctx, recoveredSourceUser, promotedBucket+"/object", http.StatusOK, payload)
	if got := sourceS3.Request(t, ctx, http.MethodGet, originalBucket+"/object", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("recovering the former master changed its pre-transition data")
	}
	t.Log("recovered source received the outage write and the new user's object after metadata catch-up")
	if _, err := link.WaitSyncReady(ctx, "source"); err != nil {
		t.Fatal(err)
	}
	fenceRGWScenarioGateway(t, ctx, link.Destination)
	for _, command := range [][]string{
		{"zone", "modify", "--master", "--default"},
		{"zonegroup", "modify", "--master", "--endpoints", peers[link.SourceZoneID]},
		{"period", "update"},
		{"period", "commit"},
	} {
		rgwScenarioAdmin(t, ctx, sourceAdmin, command...)
	}
	restartRGWScenarioGateway(t, ctx, link.Source, &sourceS3)
	assertRGWMetadataMaster(t, ctx, sourceAdmin, link.SourceZoneID)
	failedBackUser := rgwScenarioUser(t, ctx, sourceAdmin, "tc-failed-back-user", sourceS3)
	const failedBackBucket = "/tc-created-after-failback"
	failedBackUser.Request(t, ctx, http.MethodPut, failedBackBucket, nil, http.StatusOK)
	diagnosticBucket = originalBucket
	sourceS3.Request(t, ctx, http.MethodPut, originalBucket+"/during-failback", payload, http.StatusOK)
	if err := link.PullDestinationPeriod(ctx); err != nil {
		t.Fatal(err)
	}
	restartRGWScenarioGateway(t, ctx, link.Destination, &destinationS3)
	assertRGWMetadataMaster(t, ctx, destinationAdmin, link.SourceZoneID)
	waitRGWMetadataCaughtUp(t, ctx, destinationAdmin)
	waitMultisiteObject(t, ctx, destinationS3, originalBucket+"/during-failback", http.StatusOK, payload)
	diagnosticBucket = failedBackBucket
	failedBackUser.Request(t, ctx, http.MethodPut, failedBackBucket+"/object", payload, http.StatusOK)
	recoveredDestinationUser := failedBackUser
	recoveredDestinationUser.Endpoint = destinationS3.Endpoint
	waitMultisiteObject(t, ctx, recoveredDestinationUser, failedBackBucket+"/object", http.StatusOK, payload)
	promotedUser.Endpoint = destinationS3.Endpoint
	if got := promotedUser.Request(t, ctx, http.MethodGet, promotedBucket+"/object", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("failback changed the object created while destination was master")
	}
	t.Log("after failback the recovered destination received the outage write and the new user's object and retained the promotion object")
}

func TestMultiClusterRGWPlacementAcrossPromotion(t *testing.T) {
	testgate.Docker(t)
	t.Run("placement first", func(t *testing.T) { testPlacementPromotion(t, true) })
	t.Run("promotion first", func(t *testing.T) { testPlacementPromotion(t, false) })
}

// testPlacementPromotion publishes a placement before or after zone b becomes
// the metadata master, and then a change of the sync group from the new
// master. That publication must carry the group's new status and keep the
// placement: its storage class, its pools in zone b and a bucket that uses it.
func testPlacementPromotion(t *testing.T, placementFirst bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	_, image, clusters := rgwTopologyClusters(t, ctx, 2, false)
	link, err := multisite.Run(ctx, image, multisite.WithConfig(multisite.Config{
		Source: clusters[0], Destination: clusters[1], SourceZone: "a", DestinationZone: "b",
	}))
	rgwTopologyCleanup(t, link)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"a", "b"}, {"b", "a"}} {
		if _, err := link.WaitSyncReady(ctx, pair[0], pair[1]); err != nil {
			t.Fatal(err)
		}
	}
	group, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "owned", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	place := func(cluster *ceph.Container, gateway *rgw.Gateway) *placement.Placement {
		t.Helper()
		for _, name := range []string{"tc-index", "tc-extra", "tc-data"} {
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: name, PGNum: 1, Application: "rgw"}); err != nil {
				t.Fatal(err)
			}
		}
		target, err := placement.Create(ctx, gateway, placement.Config{
			Name: "tc-tier", IndexPool: "tc-index", DataExtraPool: "tc-extra",
			StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: "tc-data"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return target
	}
	var inA, inB *placement.Placement
	if placementFirst {
		inA, inB = place(clusters[0], link.Source), place(clusters[1], link.Destination)
		if err := inA.Apply(ctx, link.Source); err != nil {
			t.Fatal(err)
		}
	}
	if err := link.PullPeriod(ctx, "b", "a"); err != nil {
		t.Fatal(err)
	}
	if placementFirst {
		if err := inB.Reload(ctx, link.Destination); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := link.WaitSyncReady(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	zones := link.Zones()
	client := rgwTopologyS3(t, ctx, zones[1])
	fenceRGWScenarioGateway(t, ctx, link.Source)
	admin := rgwZoneAdmin(link, "b")
	var before string
	if placementFirst {
		before = rgwPlacementTier(t, ctx, admin, inB.Name)
	}
	for _, command := range [][]string{
		{"zone", "modify", "--master", "--default"},
		{"zonegroup", "modify", "--master", "--endpoints", zones[1].PeerEndpoint},
		{"period", "update"},
		{"period", "commit"},
	} {
		rgwScenarioAdmin(t, ctx, admin, command...)
	}
	restartRGWScenarioGateway(t, ctx, link.Destination, &client)
	assertRGWMetadataMaster(t, ctx, admin, link.DestinationZoneID)
	if !placementFirst {
		inB = place(clusters[1], link.Destination)
		if err := inB.Apply(ctx, link.Destination); err != nil {
			t.Fatal(err)
		}
		before = rgwPlacementTier(t, ctx, admin, inB.Name)
	}
	if err := link.PullPeriod(ctx, "a", "b"); err != nil {
		t.Fatal(err)
	}
	// The published group still has its first status, so an Apply without an
	// effect cannot pass.
	if err := group.SetStatus(ctx, multisite.SyncEnabled); err != nil {
		t.Fatalf("change the sync group after placement and promotion: %v", err)
	}
	if status := rgwPeriodSyncGroup(t, ctx, admin, group.ID()); status != string(multisite.SyncAllowed) {
		t.Fatalf("sync group status %q in the period before Apply, want %q", status, multisite.SyncAllowed)
	}
	if err := group.Apply(ctx); err != nil {
		t.Fatalf("apply after placement and promotion: %v", err)
	}
	if status := rgwPeriodSyncGroup(t, ctx, admin, group.ID()); status != string(multisite.SyncEnabled) {
		t.Fatalf("sync group status %q in the new master's period after Apply, want %q", status, multisite.SyncEnabled)
	}
	after := rgwPlacementTier(t, ctx, admin, inB.Name)
	if after != before {
		t.Fatalf("placement %s changed across the promotion and the sync policy:\nbefore %s\nafter  %s", inB.Name, before, after)
	}
	// Apply can restart the gateway, which gives it another host port.
	client = rgwTopologyS3(t, ctx, zones[1])
	const bucket = "/tc-tier-after-promotion"
	source := rgwBindCreateSource(t, ctx, link.Destination, rgwPlacementReplicaBounds.Inspect, nil)
	rgwPlacementWaitCreateBucketFrom(t, ctx, client, source, bucket, []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>`+inB.LocationConstraint+`</LocationConstraint></CreateBucketConfiguration>`), nil)
	requireRGWUserBucketPlacement(t, ctx, link.Destination, bucket, inB.Name)
	t.Logf("RGW_PLACEMENT_PROMOTION placement_first=%t master=%s sync_group=%s/%s placement=%s", placementFirst, zones[1].Name, group.ID(), multisite.SyncEnabled, after)
}

// rgwPlacementTier returns the placement target of name in the zonegroup and
// its pools in the zone, as the zone's own commands report them.
func rgwPlacementTier(t *testing.T, ctx context.Context, admin func(context.Context, ...string) ([]byte, error), name string) string {
	t.Helper()
	var group struct {
		Targets []struct {
			Name           string   `json:"name"`
			StorageClasses []string `json:"storage_classes"`
		} `json:"placement_targets"`
	}
	var zone struct {
		Pools []struct {
			Key   string          `json:"key"`
			Value json.RawMessage `json:"val"`
		} `json:"placement_pools"`
	}
	if err := json.Unmarshal(rgwScenarioAdmin(t, ctx, admin, "zonegroup", "get"), &group); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rgwScenarioAdmin(t, ctx, admin, "zone", "get"), &zone); err != nil {
		t.Fatal(err)
	}
	var classes []string
	for _, target := range group.Targets {
		if target.Name == name {
			classes = target.StorageClasses
		}
	}
	var pools bytes.Buffer
	for _, pool := range zone.Pools {
		if pool.Key == name {
			if err := json.Compact(&pools, pool.Value); err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(classes) == 0 || !strings.Contains(pools.String(), `"tc-data"`) {
		t.Fatalf("placement %s: storage classes %q in the zonegroup, pools %q in the zone", name, classes, pools.String())
	}
	return fmt.Sprintf("classes=%q pools=%s", classes, pools.String())
}

// rgwPeriodSyncGroup returns the status of the zonegroup's sync group id in
// the current committed period, or "" when the period does not have it.
func rgwPeriodSyncGroup(t *testing.T, ctx context.Context, admin func(context.Context, ...string) ([]byte, error), id string) string {
	t.Helper()
	var period struct {
		Map struct {
			Zonegroups []struct {
				Policy struct {
					Groups []struct{ ID, Status string } `json:"groups"`
				} `json:"sync_policy"`
			} `json:"zonegroups"`
		} `json:"period_map"`
	}
	if err := json.Unmarshal(rgwScenarioAdmin(t, ctx, admin, "period", "get", "--format", "json"), &period); err != nil {
		t.Fatal(err)
	}
	for _, zonegroup := range period.Map.Zonegroups {
		for _, group := range zonegroup.Policy.Groups {
			if group.ID == id {
				return group.Status
			}
		}
	}
	return ""
}
