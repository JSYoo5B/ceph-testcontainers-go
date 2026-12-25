//go:build all || (integration && features && (!ci || (ci_short && (!ci_batch || ci_batch_cluster_fixtures))))

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs,rgw

package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
	"github.com/testcontainers/testcontainers-go"
)

func TestRGWPlacementStorageClasses(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	testRGWPlacementStorageClasses(t)
}

func TestHostNetworkRGWPlacementStorageClasses(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	testRGWPlacementStorageClasses(t, ceph.WithHostNetwork())
}

func TestRGWPlacementRealmStorageClasses(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	image, options := harness.IntegrationImages(t)
	options = append(options, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	clusters := make([]*ceph.Container, 2)
	for i := range clusters {
		cluster, err := ceph.Run(ctx, image, options...)
		if cluster != nil {
			testcontainers.CleanupContainer(t, cluster)
		}
		if err != nil {
			t.Fatal(err)
		}
		clusters[i] = cluster
		for _, name := range []string{"tc-realm-index", "tc-realm-extra", "tc-realm-standard", "tc-realm-ia"} {
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: name, PGNum: 1, Application: "rgw"}); err != nil {
				t.Fatal(err)
			}
		}
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rgwImage := os.Getenv("CEPH_TEST_RGW_IMAGE")
	if rgwImage == "" {
		rgwImage = image
	}
	fixture, err := multisite.Run(ctx, rgwImage, multisite.WithConfig(multisite.Config{Source: clusters[0], Destination: clusters[1], SourceZone: "tc-realm-source", DestinationZone: "tc-realm-destination"}))
	if fixture != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := fixture.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		var sites []rgwDiagnosticSite
		for _, site := range []struct {
			name    string
			gateway *rgw.Gateway
		}{{"source", fixture.Source}, {"destination", fixture.Destination}} {
			sites = append(sites, rgwDiagnosticSite{Name: site.name, Gateway: site.gateway,
				Commands:  [][]string{{"sync", "status"}, {"metadata", "sync", "status"}, {"data", "sync", "status", "--source-zone", fixture.SourceZoneID}, {"sync", "error", "list"}},
				Redact:    func(data []byte) string { return rgwPlacementSafeDiagnostic(data, site.gateway) },
				RedactLog: func(data []byte) string { return rgwPlacementSafeLogDiagnostic(data, site.gateway) }, CrashExcerpt: true})
		}
		for _, line := range rgwFailureDiagnostics(context.Background(), rgwDefaultDiagnosticBounds, sites) {
			t.Log(line)
		}
	})
	// Each zone initializes data sync from its peer once, within about 20
	// seconds after its gateway can first read the peer's data log. On
	// Tentacle (20.2.4 and 20.2.5) a peer outage during that initialization
	// leaves remote shard reads outstanding when the initialization returns
	// its error, and the gateway exits with SIGSEGV in
	// RGWCoroutinesStack::operate after the retry backoff. The placement
	// commit reloads both gateways in place and Reload restarts the
	// destination, so finish initialization in both directions while both
	// gateways are steady.
	for _, pair := range [][2]string{{"tc-realm-source", "tc-realm-destination"}, {"tc-realm-destination", "tc-realm-source"}} {
		if _, err := fixture.WaitSyncReady(ctx, pair[0], pair[1]); err != nil {
			t.Fatal(err)
		}
	}
	config := placement.Config{Name: "tc-realm-tiered", IndexPool: "tc-realm-index", DataExtraPool: "tc-realm-extra", StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: "tc-realm-standard"}, {Name: "STANDARD_IA", DataPool: "tc-realm-ia"}}}
	sourcePlacement, err := placement.Create(ctx, fixture.Source, config)
	if err != nil {
		t.Fatal(err)
	}
	destinationPlacement, err := placement.Create(ctx, fixture.Destination, config)
	if err != nil {
		t.Fatal(err)
	}
	if sourcePlacement.RealmID == "" || sourcePlacement.RealmID != destinationPlacement.RealmID || sourcePlacement.ZonegroupID != destinationPlacement.ZonegroupID || sourcePlacement.ZoneID == destinationPlacement.ZoneID {
		t.Fatal("multisite placement scopes are not exact native identities")
	}
	if err := destinationPlacement.Apply(ctx, fixture.Destination); err == nil {
		t.Fatal("secondary zone published a realm placement")
	}
	// Native period update can stage a change without publishing it. Restore
	// the zonegroup object afterward so only the staging period differs; Apply
	// must inspect that pending policy before its own period update overwrites it.
	groupData, err := fixture.Source.Admin(ctx, "zonegroup", "get")
	var nativeGroup struct {
		APIName string `json:"api_name"`
	}
	if err != nil || json.Unmarshal(groupData, &nativeGroup) != nil || nativeGroup.APIName == "" {
		t.Fatal("cannot inspect native realm zonegroup API name")
	}
	if _, err := fixture.Source.Admin(ctx, "zonegroup", "modify", "--api-name", nativeGroup.APIName+"-pending"); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.Source.Admin(ctx, "period", "update"); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.Source.Admin(ctx, "zonegroup", "modify", "--api-name", nativeGroup.APIName); err != nil {
		t.Fatal(err)
	}
	stagingArgs := []string{"period", "get", "--period", sourcePlacement.RealmID + ":staging", "--epoch", "1"}
	stagedBefore, err := fixture.Source.Admin(ctx, stagingArgs...)
	if err != nil {
		t.Fatal(err)
	}
	if err := sourcePlacement.Apply(ctx, fixture.Source); err == nil || !strings.Contains(err.Error(), "existing staging period") {
		t.Fatalf("unrelated staged policy was not refused before overwrite: %v", err)
	}
	stagedAfter, err := fixture.Source.Admin(ctx, stagingArgs...)
	var before, after any
	if err != nil || json.Unmarshal(stagedBefore, &before) != nil || json.Unmarshal(stagedAfter, &after) != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("refused native staging period was changed")
	}
	// The test explicitly restages the restored zonegroup before permitting
	// publication; only the matching placement target now differs from current.
	if _, err := fixture.Source.Admin(ctx, "period", "update"); err != nil {
		t.Fatal(err)
	}
	timeline := &rgwGatewayTimeline{}
	gateways := map[string]rgwContainerStateReader{"source": fixture.Source, "destination": fixture.Destination}
	checkpoint := func(label string) {
		t.Log(timeline.Gateways(ctx, label, rgwPlacementReplicaBounds.Inspect, gateways, []string{"source", "destination"}))
	}
	replies := &losePlacementReplies{Container: fixture.Source.Container}
	restore := harness.SwapGatewayContainer(clusters[0], fixture.Source, replies)
	err = sourcePlacement.Apply(ctx, fixture.Source)
	if err == nil || replies.updates != 1 || replies.commits != 0 {
		t.Fatalf("Apply after lost native update reply: %v, updates=%d commits=%d", err, replies.updates, replies.commits)
	}
	err = sourcePlacement.Apply(ctx, fixture.Source)
	if err == nil {
		err = sourcePlacement.Apply(ctx, fixture.Source)
	}
	restore()
	if err != nil || replies.updates != 2 || replies.commits != 1 {
		t.Fatalf("Apply and retry after lost native commit reply: %v, updates=%d commits=%d", err, replies.updates, replies.commits)
	}
	checkpoint("after source Apply")
	if err := fixture.PullDestinationPeriod(ctx); err != nil {
		t.Fatal(err)
	}
	checkpoint("after PullDestinationPeriod")
	if err := destinationPlacement.Reload(ctx, fixture.Destination); err != nil {
		t.Fatal(err)
	}
	checkpoint("after destination Reload")
	for _, option := range []string{"rgw_sync_lease_period", "rgw_meta_sync_poll_interval", "rgw_data_sync_poll_interval"} {
		value, err := clusters[1].Ceph(ctx, "config", "get", "client.admin", option)
		if placementPollOptionAbsent(option, err) {
			t.Logf("native destination central config %s is unavailable", option)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("native destination central config %s=%s (seconds)", option, strings.TrimSpace(string(value)))
	}
	endpoints := make([]string, 2)
	for i, gateway := range []*rgw.Gateway{fixture.Source, fixture.Destination} {
		endpoints[i], err = gateway.S3Endpoint(ctx)
		if err != nil {
			t.Fatal(err)
		}
	}
	clients := []harness.S3HTTPClient{{Endpoint: endpoints[0], AccessKey: fixture.Source.AccessKey, SecretKey: fixture.Source.SecretKey, Region: fixture.Source.Region, HTTP: &http.Client{Timeout: 30 * time.Second}}, {Endpoint: endpoints[1], AccessKey: fixture.Source.AccessKey, SecretKey: fixture.Source.SecretKey, Region: fixture.Destination.Region, HTTP: &http.Client{Timeout: 30 * time.Second}}}
	const bucket = "/tc-realm-placement-bucket"
	body := []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>` + sourcePlacement.LocationConstraint + `</LocationConstraint></CreateBucketConfiguration>`)
	checkpoint("before the first source request")
	createSource := rgwBindCreateSource(t, ctx, fixture.Source, rgwPlacementReplicaBounds.Inspect, timeline)
	rgwPlacementWaitCreateBucketFrom(t, ctx, clients[0], createSource, bucket, body, timeline)
	payload := bytes.Repeat([]byte("realm-selected-storage-class\n"), 4096)
	source := rgwPlacementBindSource(t, ctx, fixture.Source)
	rgwPlacementRequest(t, ctx, clients[0], http.MethodPut, bucket+"/replicated", payload, "STANDARD_IA", http.StatusOK)
	rgwPlacementWaitReplica(t, ctx, clients[1], source, bucket+"/replicated", payload)
	var replicaListing struct {
		Contents []struct{ Key, StorageClass string } `xml:"Contents"`
	}
	if err := xml.Unmarshal(clients[1].Request(t, ctx, http.MethodGet, bucket+"?list-type=2", nil, http.StatusOK), &replicaListing); err != nil || len(replicaListing.Contents) != 1 || replicaListing.Contents[0].Key != "replicated" || replicaListing.Contents[0].StorageClass != "STANDARD_IA" {
		t.Fatalf("replica did not retain STANDARD_IA: %+v error=%v", replicaListing, err)
	}
	harness.RGWPlacementPoolPayload(t, ctx, clusters[1], "tc-realm-ia", "replicated STANDARD_IA", payload)
	for _, gateway := range []*rgw.Gateway{fixture.Source, fixture.Destination} {
		state, err := (map[*rgw.Gateway]*placement.Placement{fixture.Source: sourcePlacement, fixture.Destination: destinationPlacement}[gateway]).Status(ctx)
		if err != nil || state.DefaultPlacement != "default-placement" {
			t.Fatal("realm publication changed native default or lost zone-local mapping")
		}
	}
	clients[0].Request(t, ctx, http.MethodDelete, bucket+"/replicated", nil, http.StatusNoContent)
	clients[0].Request(t, ctx, http.MethodDelete, bucket, nil, http.StatusNoContent)
	t.Log("matching zone-local placement mappings published through metadata-master guarded period commit; secondary publication refused, named bucket STANDARD_IA object replicated across native zones")
}

// Quincy lacks the poll options. Only the MON's unknown-key response for
// the requested diagnostic is optional, even among ENOENT failures.
func placementPollOptionAbsent(option string, err error) bool {
	var failure *ceph.NativeFailure
	return (option == "rgw_meta_sync_poll_interval" || option == "rgw_data_sync_poll_interval") &&
		errors.As(err, &failure) && failure.Program == "ceph" && failure.ExitCode == 2 && failure.Errno == "ENOENT" &&
		failure.Reason == "Error ENOENT: unrecognized key '"+option+"'"
}
