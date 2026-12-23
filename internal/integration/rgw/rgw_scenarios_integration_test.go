//go:build all || (integration && multicluster && (!ci || (ci_multicluster && (!ci_batch || ci_batch_multicluster_topology_rgw_master_failover))))

//ci: timeout=60m job-timeout=70 image-roles=essential,client,rgw

package rgw_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
)

// This is a quiescent planned metadata-master change. It fences the current
// gateway, verifies metadata catch-up, and explicitly recovers the old site
// with a period pull before performing the same sequence for failback.
func TestMultiClusterRGWMetadataMasterFailover(t *testing.T) {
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
	t.Run("placement first", func(t *testing.T) { testPlacementPromotion(t, true) })
	t.Run("promotion first", func(t *testing.T) { testPlacementPromotion(t, false) })
}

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
	place := func(cluster *ceph.Container, gateway *rgw.Gateway) {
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
		if err := target.Apply(ctx, gateway); err != nil {
			t.Fatal(err)
		}
	}
	if placementFirst {
		place(clusters[0], link.Source)
	}
	if err := link.PullPeriod(ctx, "b", "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := link.WaitSyncReady(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	zones := link.Zones()
	client := rgwTopologyS3(t, ctx, zones[1])
	fenceRGWScenarioGateway(t, ctx, link.Source)
	admin := rgwZoneAdmin(link, "b")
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
		place(clusters[1], link.Destination)
	}
	if err := link.PullPeriod(ctx, "a", "b"); err != nil {
		t.Fatal(err)
	}
	if err := group.Apply(ctx); err != nil {
		t.Fatalf("apply after placement and promotion: %v", err)
	}
}
