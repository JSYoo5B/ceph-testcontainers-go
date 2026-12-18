//go:build all || (integration && multicluster && features)

package rgw_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/testcontainers/testcontainers-go"
)

func testRGWOwnedSyncPolicy(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	// A single OSD per independent cluster is sufficient for protocol and
	// selective-sync fixtures; this scenario does not test storage redundancy.
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	source, destination, _, _ := harness.NewMultiClusterPair(t, opts...)
	essentialImage, _ := harness.IntegrationImages(t)
	image := os.Getenv("CEPH_TEST_RGW_IMAGE")
	if image == "" {
		image = essentialImage
	}
	link, err := multisite.Run(ctx, image, multisite.WithConfig(multisite.Config{Source: source, Destination: destination, Realm: "tc-owned-sync", SourceZone: "source", DestinationZone: "destination"}))
	if link != nil {
		t.Cleanup(func() {
			if t.Failed() {
				for _, name := range []string{"source", "destination"} {
					inspect, stop := context.WithTimeout(context.Background(), 35*time.Second)
					status, statusErr := link.SyncStatus(inspect, name)
					stop()
					t.Logf("owned sync diagnostic zone=%s status=%+v error=%v", name, status, statusErr)
				}
			}
			cleanup, stop := context.WithTimeout(context.Background(), 3*time.Minute)
			defer stop()
			if err := link.Terminate(cleanup); err != nil {
				t.Errorf("terminate owned RGW sync fixture: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	global, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "selective", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	symmetric := multisite.SyncFlowConfig{ID: "owned-pair", Zones: []string{"source", "destination"}}
	if err := global.CreateFlow(ctx, symmetric); err != nil {
		t.Fatal(err)
	}
	if err := global.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "permission", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := global.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	sourceEndpoint, err := link.Source.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	destinationEndpoint, err := link.Destination.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sourceS3 := harness.S3HTTPClient{Endpoint: sourceEndpoint, AccessKey: link.Source.AccessKey, SecretKey: link.Source.SecretKey, Region: link.Source.Region, HTTP: &http.Client{Timeout: 15 * time.Second}}
	destinationS3 := sourceS3
	destinationS3.Endpoint = destinationEndpoint
	started := time.Now()
	status, err := link.WaitSyncReady(ctx, "destination", "source")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("native readiness after policy reload: elapsed=%s period=%s realm_epoch=%d metadata_shards=%d data=%+v", time.Since(started).Round(time.Millisecond), status.PeriodID, status.RealmEpoch, status.Metadata.IncrementalShards, status.DataSources)
	const selected, localOnly = "/tc-owned-selected", "/tc-owned-local-only"
	sourceS3.Request(t, ctx, http.MethodPut, selected, nil, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, localOnly, nil, http.StatusOK)
	// Each policy change below is followed by a watch of its import. The
	// destination may finish importing before the watch's baseline, which
	// is valid; stage progression is covered by the scripted unit test.
	bucket, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: "tc-owned-selected"}, multisite.SyncGroupConfig{ID: "selected-prefix", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "prefix", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "published/"}); err != nil {
		t.Fatal(err)
	}
	if err := bucket.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	watchOwnedBucketPolicyImport(t, ctx, bucket, nil)
	payload := bytes.Repeat([]byte("owned RGW selective sync fixture\n"), 2048)
	for _, path := range []string{selected + "/published/selected", selected + "/private/excluded", localOnly + "/published/excluded"} {
		sourceS3.Request(t, ctx, http.MethodPut, path, payload, http.StatusOK)
		if got := sourceS3.Request(t, ctx, http.MethodGet, path, nil, http.StatusOK); !bytes.Equal(got, payload) {
			t.Fatal("source changed selective-sync payload")
		}
	}
	harness.WaitOwnedSyncObject(t, ctx, destinationS3, selected+"/published/selected", http.StatusOK, payload)
	harness.WaitOwnedBucketCheckpoint(t, ctx, bucket, "prefix")
	waitRGWScenarioResponse(t, ctx, destinationS3, http.MethodHead, localOnly, http.StatusOK)
	destinationS3.Request(t, ctx, http.MethodPut, selected+"/published/reverse-excluded", payload, http.StatusOK)
	if _, err := link.WaitSyncReady(ctx, "destination", "source"); err != nil {
		t.Fatal(err)
	}
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second,
		harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/private/excluded"},
		harness.RGWAbsentObject{Client: destinationS3, Path: localOnly + "/published/excluded"},
		harness.RGWAbsentObject{Client: sourceS3, Path: selected + "/published/reverse-excluded"},
	)
	t.Log("owned policy replicated matching bucket/prefix bytes and excluded another prefix, another bucket and the reverse direction during 35 seconds")
	if err := bucket.SetStatus(ctx, multisite.SyncForbidden); err != nil {
		t.Fatal(err)
	}
	watchOwnedBucketPolicyImport(t, ctx, bucket, nil)
	waitOwnedBucketDisabled(t, ctx, link, bucket, "prefix")
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/published/while-forbidden", payload, http.StatusOK)
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/published/while-forbidden"})
	if got := destinationS3.Request(t, ctx, http.MethodGet, selected+"/published/selected", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("forbidden policy changed earlier replicated bytes")
	}
	if err := bucket.SetStatus(ctx, multisite.SyncEnabled); err != nil {
		t.Fatal(err)
	}
	watchOwnedBucketPolicyImport(t, ctx, bucket, nil)
	if _, err := link.WaitSyncReady(ctx, "destination"); err != nil {
		t.Fatal(err)
	}
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/published/after-enabled", payload, http.StatusOK)
	harness.WaitOwnedSyncObject(t, ctx, destinationS3, selected+"/published/after-enabled", http.StatusOK, payload)
	reconcileOwnedBucketCheckpoint(t, ctx, link, bucket, "prefix")
	t.Log("dynamic forbidden status stopped selected future writes during 35 seconds; enabled restored exact future bytes/checkpoint and retained earlier copies")
	// A bucket update changes future selection without committing/restarting
	// the realm. Preserve copied objects while checking the new positive path.
	if err := bucket.SetPipePrefix(ctx, "prefix", "reports/"); err != nil {
		t.Fatal(err)
	}
	watchOwnedBucketPolicyImport(t, ctx, bucket, nil)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/reports/after-update", payload, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/published/after-update", payload, http.StatusOK)
	harness.WaitOwnedSyncObject(t, ctx, destinationS3, selected+"/reports/after-update", http.StatusOK, payload)
	reconcileOwnedBucketCheckpoint(t, ctx, link, bucket, "prefix")
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/published/after-update"})
	sourceS3.Request(t, ctx, http.MethodDelete, selected+"/reports/after-update", nil, http.StatusNoContent)
	harness.WaitOwnedSyncObject(t, ctx, destinationS3, selected+"/reports/after-update", http.StatusNotFound, nil)
	copy := *bucket
	if err := bucket.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := (&copy).Remove(ctx); err != nil {
		t.Fatal(err)
	}
	// The removal reaches the destination through its metadata sync, like
	// any other policy change. Write the object it must exclude only after
	// the destination's bucket instance no longer carries the group, so the
	// absence below does not depend on that import winning a race with the
	// object's data sync.
	watchOwnedBucketPolicyImport(t, ctx, bucket, nil)
	if status, err := (&copy).WaitBucketPolicyReady(ctx, "destination"); err != nil || !status.Imported {
		t.Fatalf("a copy of the removed handle did not observe the imported removal: %+v %v", status, err)
	}
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/reports/after-removal", payload, http.StatusOK)
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/reports/after-removal"})
	if got := destinationS3.Request(t, ctx, http.MethodGet, selected+"/published/selected", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("sync group removal changed earlier replicated object bytes")
	}
	// A recreated bucket name is a different server fixture. The old policy
	// handle must refuse removal and leave the replacement's data unchanged.
	const reused = "/tc-owned-recreated"
	sourceS3.Request(t, ctx, http.MethodPut, reused, nil, http.StatusOK)
	old, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: "tc-owned-recreated"}, multisite.SyncGroupConfig{ID: "old-instance", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := old.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "old", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	sourceS3.Request(t, ctx, http.MethodDelete, reused, nil, http.StatusNoContent)
	sourceS3.Request(t, ctx, http.MethodPut, reused, nil, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, reused+"/replacement", payload, http.StatusOK)
	if err := old.Remove(ctx); err == nil {
		t.Fatal("old owned handle removed policy on a recreated bucket name")
	}
	// The import watch pins the bucket instance as well: the old handle's
	// first read refuses the replacement instead of watching its import.
	if w, err := old.WatchBucketPolicy(ctx, ceph.WatchConfig{Interval: time.Second}, "destination"); err == nil || w != nil || !strings.Contains(err.Error(), "recreated") {
		if w != nil {
			_ = w.Stop()
		}
		t.Fatalf("policy import watch accepted a recreated bucket: %v", err)
	}
	if got := sourceS3.Request(t, ctx, http.MethodGet, reused+"/replacement", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("recreated bucket removal guard changed replacement payload")
	}
	watchOwnedBucketPolicyImportOfAnUnimportedBucket(t, ctx, link, sourceS3, &destinationS3)
	// Directional native identity is a pair; symmetrical removal uses its
	// owned name. Exercise both without broadening the directional pipe.
	if err := global.CreateFlow(ctx, multisite.SyncFlowConfig{SourceZone: "source", DestinationZone: "destination"}); err != nil {
		t.Fatal(err)
	}
	if err := global.RemoveFlow(ctx, symmetric); err != nil {
		t.Fatal(err)
	}
	if err := global.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := global.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("dynamic prefix update/deletion and owned group removal retained old replicas; recreated native bucket instance refused stale-handle removal and import watch")
}

// watchOwnedBucketPolicyImport follows the import of group's policy into the
// destination with WatchBucketPolicy until the watch ends after its imported
// status. An already-imported baseline is a complete, valid watch: native
// import timing is not controlled here, so earlier stages are only logged.
// onBaseline, when set, runs on the baseline before the next event is read.
func watchOwnedBucketPolicyImport(t *testing.T, ctx context.Context, group *multisite.SyncGroup, onBaseline func(multisite.BucketPolicyWatchEvent)) {
	t.Helper()
	started := time.Now()
	w, err := group.WatchBucketPolicy(ctx, ceph.WatchConfig{Interval: time.Second, Buffer: 256}, "destination")
	if err != nil {
		t.Fatal(err)
	}
	// Deferred, not a cleanup: the watch must stop before ctx is cancelled.
	defer func() { _ = w.Stop() }()
	var first, last multisite.BucketPolicyWatchEvent
	partial := false
	deadline := time.After(4 * time.Minute)
	for ended := false; !ended; {
		select {
		case e, ok := <-w.Events():
			if !ok {
				ended = true
				break
			}
			if e.Payload == nil {
				t.Logf("policy import gap: %s", harness.RGWSyncDiagnosticError(e.Err))
				continue
			}
			t.Logf("policy import watch event %d %s period=%t policy=%t buckets=%t imported=%t err=%s", e.Sequence, e.Kind, e.Payload.PeriodImported, e.Payload.PolicyImported, e.Payload.BucketsImported, e.Payload.Imported, harness.RGWSyncDiagnosticError(e.Err))
			if e.Sequence == 1 {
				first = e
				if onBaseline != nil {
					onBaseline(e)
				}
			}
			if e.Payload.PeriodID != first.Payload.PeriodID || e.Payload.RealmEpoch != first.Payload.RealmEpoch || e.Payload.Bucket != first.Payload.Bucket || e.Payload.ZoneID != first.Payload.ZoneID {
				t.Fatalf("the policy import watch changed identity: %+v %+v", *first.Payload, *e.Payload)
			}
			if !e.Payload.Imported {
				partial = true
			}
			last = e
		case <-deadline:
			t.Fatal("the policy import watch did not end within 4m")
		}
	}
	if err := w.Stop(); err != nil || last.Payload == nil || !last.Payload.Imported || last.Err != nil {
		t.Fatalf("the policy import watch ended with %v after %+v", err, last)
	}
	t.Logf("bucket policy import watched before future writes: elapsed=%s events=%d partial=%t group=%s period=%s zone=%s/%s bucket=%s/%s:%s", time.Since(started).Round(time.Millisecond), last.Sequence, partial, last.Payload.GroupID, last.Payload.PeriodID, last.Payload.Zone, last.Payload.ZoneID, last.Payload.Bucket.Tenant, last.Payload.Bucket.Name, last.Payload.Bucket.ID)
}

func reconcileOwnedBucketCheckpoint(t *testing.T, ctx context.Context, link *multisite.Fixture, group *multisite.SyncGroup, pipe string) {
	t.Helper()
	before, err := group.BucketSyncStatus(ctx, pipe, "source", "destination")
	if err != nil || before.State != "incremental" || before.Shards <= 0 {
		t.Fatalf("explicit bucket reconciliation requires its exact enabled incremental checkpoint: state=%s error=%v", before.State, err)
	}
	destination := before.DestinationBucket.Name
	if before.DestinationBucket.Tenant != "" {
		destination = before.DestinationBucket.Tenant + "/" + destination
	}
	args := []string{"bucket", "sync", "run", "--bucket", destination, "--bucket-id", before.DestinationBucket.ID, "--source-zone", before.SourceZoneID, "--source-bucket", before.SourceBucket.Name, "--source-bucket-id", before.SourceBucket.ID}
	if before.SourceBucket.Tenant != "" {
		args = append(args, "--source-tenant", before.SourceBucket.Tenant)
	}
	// Policy reactivation need not revisit every previously disabled shard.
	// Explicitly resume existing native logs with the current policy. Do not
	// initialize/reset markers or override filters, permissions or lock leases.
	run, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	if _, err := link.ZoneAdmin(run, before.Zone, args...); err != nil {
		t.Fatalf("run exact owned bucket reconciliation: %v", err)
	}
	after := harness.WaitOwnedBucketCheckpoint(t, ctx, group, pipe)
	if after.RealmID != before.RealmID || after.PeriodID != before.PeriodID || after.SourceZoneID != before.SourceZoneID || after.ZoneID != before.ZoneID || after.SourceBucket != before.SourceBucket || after.DestinationBucket != before.DestinationBucket {
		t.Fatal("bucket reconciliation changed the captured zone/period/bucket identities")
	}
	t.Logf("explicit native bucket sync run preserved current policy/identities and caught up previous logs: prior_behind=%d", before.BehindShards)
}

func waitOwnedBucketDisabled(t *testing.T, ctx context.Context, link *multisite.Fixture, group *multisite.SyncGroup, pipe string) {
	t.Helper()
	if _, err := link.WaitSyncReady(ctx, "destination"); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	started := time.Now()
	var status multisite.BucketSyncStatus
	var lastErr error
	for {
		status, lastErr = group.BucketSyncStatus(wait, pipe, "source", "destination")
		if wait.Err() == nil && lastErr == nil && !status.CaughtUp && (status.State == "stopped" || status.State == "disabled_or_no_sources") {
			t.Logf("native forbidden bucket policy observed before excluded write: elapsed=%s state=%s", time.Since(started).Round(time.Millisecond), status.State)
			return
		}
		select {
		case <-wait.Done():
			t.Fatalf("wait forbidden RGW bucket policy: %v; state=%s; last_error=%v", wait.Err(), status.State, lastErr)
		case <-time.After(time.Second):
		}
	}
}

// watchOwnedBucketPolicyImportOfAnUnimportedBucket watches the policy of a
// bucket that the destination cannot import yet. The destination's metadata
// sync runs in its gateway, so with that gateway stopped the bucket created
// next stays unknown to the destination, as an import slower than one read's
// QueryTimeout looks. The watch must start at the bucket stage and observe the
// import after the gateway is back. It runs last among the data checks: the
// gateway restart is not part of the other assertions.
func watchOwnedBucketPolicyImportOfAnUnimportedBucket(t *testing.T, ctx context.Context, link *multisite.Fixture, sourceS3 harness.S3HTTPClient, destinationS3 *harness.S3HTTPClient) {
	t.Helper()
	const name = "tc-owned-unimported"
	fenceRGWScenarioGateway(t, ctx, link.Destination)
	sourceS3.Request(t, ctx, http.MethodPut, "/"+name, nil, http.StatusOK)
	group, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: name}, multisite.SyncGroupConfig{ID: "unimported", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "all", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := group.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	watchOwnedBucketPolicyImport(t, ctx, group, func(baseline multisite.BucketPolicyWatchEvent) {
		if baseline.Err != nil || !baseline.Payload.PeriodImported || baseline.Payload.BucketsImported || baseline.Payload.Imported {
			t.Fatalf("the destination with a stopped gateway reported the new bucket imported: %+v", baseline)
		}
		// Past one read's 30-second QueryTimeout, which bounded the first
		// read while a bucket not imported yet was a failed read.
		time.Sleep(35 * time.Second)
		restartRGWScenarioGateway(t, ctx, link.Destination, destinationS3)
	})
	if err := group.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("the import watch started while the destination had not imported the bucket, and observed the import after its gateway restarted")
}
