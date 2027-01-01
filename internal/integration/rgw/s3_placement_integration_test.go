package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
	"github.com/testcontainers/testcontainers-go"
)

func TestRGWPlacementStorageClasses(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWPlacementStorageClasses(t)
}

func TestHostNetworkRGWPlacementStorageClasses(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWPlacementStorageClasses(t, ceph.WithHostNetwork())
}

// The gateway names a realm that is not the cluster's default and no zone, so
// it runs in that realm's default zone. zone get and zonegroup get with only
// the realm read the default realm's instead.
func TestRGWPlacementNonDefaultRealm(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	// Only the RGW role image has radosgw-admin, so a gateway of the default
	// zone creates the realms.
	setup, err := rgw.Start(ctx, cluster, rgw.Config{Name: "realm-setup", SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	// Gateway.Admin refuses a scope other than the gateway's own.
	native := func(gateway *rgw.Gateway, args ...string) string {
		t.Helper()
		return harness.ExecOutput(t, ctx, gateway, append([]string{"radosgw-admin", "--conf", "/etc/ceph/ceph.conf", "--keyring", "/etc/ceph/ceph.client.admin.keyring"}, args...)...)
	}
	for _, realm := range []string{"tc-other", "tc-app"} {
		create := []string{"realm", "create", "--rgw-realm", realm}
		if realm == "tc-other" {
			create = append(create, "--default")
		}
		group, zone := []string{"--rgw-zonegroup", realm + "-group"}, []string{"--rgw-zone", realm + "-zone"}
		var created struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(native(setup, create...)), &created); err != nil || created.ID == "" {
			t.Fatalf("realm create returned no ID: %v", err)
		}
		for _, command := range [][]string{
			slices.Concat([]string{"zonegroup", "create", "--rgw-realm", realm, "--master", "--default"}, group),
			// Quincy stores an empty realm ID in a zone created by realm name alone.
			slices.Concat([]string{"zone", "create", "--rgw-realm", realm, "--realm-id", created.ID, "--master", "--default"}, group, zone),
			slices.Concat([]string{"period", "update", "--commit", "--rgw-realm", realm}, group, zone),
		} {
			native(setup, command...)
		}
	}
	if err := setup.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{Realm: "tc-app"})
	if err != nil {
		t.Fatal(err)
	}
	place := func(name string) (*placement.Placement, error) {
		for _, pool := range []string{name + "-index", name + "-extra", name + "-data"} {
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 1, Application: "rgw"}); err != nil && !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatal(err)
			}
		}
		return placement.Create(ctx, gateway, placement.Config{
			Name: name, IndexPool: name + "-index", DataExtraPool: name + "-extra",
			StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: name + "-data"}},
		})
	}
	first, err := place("tc-first")
	if err != nil {
		t.Fatal(err)
	}
	// The zone is the realm's metadata master: one change at a time.
	stored := func() string {
		return native(gateway, "zonegroup", "get", "--rgw-realm", "tc-app", "--rgw-zonegroup", "tc-app-group")
	}
	before := stored()
	if !strings.Contains(before, `"tc-first"`) {
		t.Fatalf("the created placement is not in the gateway's zonegroup: %s", before)
	}
	if _, err := place("tc-second"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply the earlier") {
		t.Fatalf("a second placement was created before the first was applied: %v", err)
	}
	if after := stored(); after != before {
		t.Fatalf("the refused placement changed the zonegroup:\n%s\n%s", before, after)
	}
	if err := first.Apply(ctx, gateway); err != nil {
		t.Fatal(err)
	}
	second, err := place("tc-second")
	if err != nil {
		t.Fatalf("a placement after the first was applied: %v", err)
	}
	if err := second.Apply(ctx, gateway); err != nil {
		t.Fatal(err)
	}
	if err := second.Reload(ctx, gateway); err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: gateway.AccessKey, SecretKey: gateway.SecretKey, Region: gateway.Region, HTTP: &http.Client{Timeout: 30 * time.Second}}
	createSource := rgwBindCreateSource(t, ctx, gateway, rgwPlacementReplicaBounds.Inspect, nil)
	for _, target := range []*placement.Placement{first, second} {
		body := []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>` + target.LocationConstraint + `</LocationConstraint></CreateBucketConfiguration>`)
		rgwPlacementWaitCreateBucketFrom(t, ctx, client, createSource, "/"+target.Name+"-bucket", body, nil)
	}
	// Before Ceph 19 the statistics come from the notification pool of the
	// gateway's zone. The default realm has no queue of this name.
	form := url.Values{"Action": {"CreateTopic"}, "Name": {"tc-queue"},
		"Attributes.entry.1.key": {"push-endpoint"}, "Attributes.entry.1.value": {"http://127.0.0.1:9"},
		"Attributes.entry.2.key": {"persistent"}, "Attributes.entry.2.value": {"true"}}
	harness.S3FeatureRequest(t, ctx, client, http.MethodPost, "/", []byte(form.Encode()), http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, http.StatusOK)
	snapshot, err := notification.Queue(ctx, gateway, notification.Topic{Name: "tc-queue"}, notification.Sample{})
	if err != nil || snapshot.Stats.Entries != 0 {
		t.Fatalf("queue of the gateway's own zone: %+v %v", snapshot, err)
	}
}

func TestRGWPlacementRealmStorageClasses(t *testing.T) {
	testgate.Docker(t)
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
	// A removed sync group can remain in the staging period. Apply would refuse
	// to overwrite it, so Create has to refuse before it stores the target.
	staged, err := fixture.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "tc-staged", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.Source.Admin(ctx, "period", "update"); err != nil {
		t.Fatal(err)
	}
	if err := staged.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	storedBefore, err := fixture.Source.Admin(ctx, "zonegroup", "get")
	if err != nil {
		t.Fatal(err)
	}
	if refused, err := placement.Create(ctx, fixture.Source, config); !errors.Is(err, ceph.ErrInvalidRequest) || refused != nil {
		t.Fatalf("a placement was created over a staged change: %v", err)
	}
	if storedAfter, err := fixture.Source.Admin(ctx, "zonegroup", "get"); err != nil || !bytes.Equal(storedBefore, storedAfter) {
		t.Fatalf("the refused Create changed the zonegroup: %v", err)
	}
	// The group's own Apply did not stage this period, so the test restores it.
	if _, err := fixture.Source.Admin(ctx, "period", "update"); err != nil {
		t.Fatal(err)
	}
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
	// The master holds one unapplied change at a time, whichever kind it is.
	if _, err := fixture.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "tc-early", Status: multisite.SyncAllowed}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a sync group was created over an unapplied placement: %v", err)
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
		if err != nil {
			if err := placementPollOptionAbsent(option, err, func() ([]byte, error) {
				return clusters[1].Ceph(ctx, "config", "ls")
			}); err != nil {
				t.Fatal(err)
			}
			t.Logf("native destination central config %s is unavailable", option)
			continue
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

// placementPollOptionAbsent returns nil only when the MON does not know the
// poll option, which Quincy lacks. From 17.2.4 the failed config get names the
// unknown key. Earlier patches answer it with a bare ENOENT, which does not say
// what is missing, so the option also has to be missing from config ls, in a
// list that has the lease option of the same daemon. config help is no evidence:
// its explanation never reaches the reply.
func placementPollOptionAbsent(option string, getErr error, list func() ([]byte, error)) error {
	if option != "rgw_meta_sync_poll_interval" && option != "rgw_data_sync_poll_interval" {
		return getErr
	}
	if cephENOENT(getErr, "Error ENOENT: unrecognized key '"+option+"'") {
		return nil
	}
	if !cephENOENT(getErr, "Error ENOENT:") {
		return getErr
	}
	known, err := list()
	if err != nil {
		return fmt.Errorf("config get %s: %w; list the known options: %w", option, getErr, err)
	}
	names := strings.Fields(string(known))
	if !slices.Contains(names, "rgw_sync_lease_period") {
		return fmt.Errorf("config get %s: %w; config ls is incomplete, it has %d options without rgw_sync_lease_period", option, getErr, len(names))
	}
	if slices.Contains(names, option) {
		return fmt.Errorf("config get %s failed although config ls has the option: %w", option, getErr)
	}
	return nil
}

func cephENOENT(err error, reason string) bool {
	var failure *ceph.NativeFailure
	return errors.As(err, &failure) && failure.Program == "ceph" && failure.ExitCode == 2 &&
		failure.Errno == "ENOENT" && failure.Reason == reason
}
