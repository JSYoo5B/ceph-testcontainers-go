package rgw_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// An unrelated policy commit advances a period's epoch with the same master.
// Both watches must end even though their bucket and selected policy survive.
func TestMultiClusterRGWSyncWatchSamePeriodCommit(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	link, source, destination := newRGWScenario(t, ctx, "tc-watch-period")
	global, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "permission", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := global.CreateFlow(ctx, multisite.SyncFlowConfig{ID: "pair", Zones: []string{"source", "destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := global.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "all", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := global.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	refreshSyncWatchEndpoints(t, ctx, link, &source, &destination)
	const bucket = "tc-watch-period-bucket"
	createMultisiteBucket(t, ctx, link, source, "/"+bucket, nil)
	group, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: bucket}, multisite.SyncGroupConfig{ID: "watched", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "all", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := group.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	waitRGWScenarioBucketPolicyImport(t, ctx, link, group)
	seed := []byte("watched policy checkpoint before unrelated commit")
	source.Request(t, ctx, http.MethodPut, "/"+bucket+"/seed", seed, http.StatusOK)
	waitMultisiteObject(t, ctx, destination, "/"+bucket+"/seed", http.StatusOK, seed)
	harness.WaitOwnedBucketCheckpoint(t, ctx, group, "all")
	if _, err := link.WaitSyncReady(ctx, "destination", "source"); err != nil {
		t.Fatal(err)
	}
	type periodVersion struct {
		ID         string `json:"id"`
		Epoch      uint64 `json:"epoch"`
		RealmEpoch uint64 `json:"realm_epoch"`
		Master     string `json:"master_zone"`
	}
	readPeriod := func() periodVersion {
		t.Helper()
		data, err := link.ZoneAdmin(ctx, "source", "period", "get", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var period periodVersion
		if err := json.Unmarshal(data, &period); err != nil || period.ID == "" || period.Epoch == 0 || period.Master == "" {
			t.Fatalf("period version %+v: %v", period, err)
		}
		return period
	}
	checkCommit := func(period periodVersion, zone multisite.SyncStatus, bucket multisite.BucketSyncStatus) {
		t.Helper()
		if zone.PeriodID != period.ID || zone.RealmEpoch != period.RealmEpoch || zone.PeriodEpoch() != period.Epoch ||
			bucket.PeriodID != period.ID || bucket.RealmEpoch != period.RealmEpoch || bucket.PeriodEpoch() != period.Epoch {
			t.Fatalf("native period %+v differs from zone %+v or bucket %+v", period, zone, bucket)
		}
		requireMetadataSync(t, expect.MultisiteMetadataSync{Zone: "destination", Baseline: zone}, zone)
		requireBucketSync(t, bucket, bucket)
	}
	before := readPeriod()
	cfg := ceph.WatchConfig{Interval: time.Second, QueryTimeout: time.Minute}
	zoneWatch, err := link.WatchSync(ctx, cfg, "destination", "source")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = zoneWatch.Stop() }()
	bucketWatch, err := group.WatchBucketSync(ctx, cfg, "all", "source", "destination")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bucketWatch.Stop() }()
	baseline := waitSyncEvent(t, zoneWatch, "baseline", time.Second, func(e multisite.SyncWatchEvent) bool { return true })
	if baseline.Kind != ceph.WatchBaseline || !baseline.Ready {
		t.Fatalf("zone baseline %+v", baseline)
	}
	bucketBaseline := waitBucketEvent(t, bucketWatch, "baseline", time.Second, func(e multisite.BucketSyncWatchEvent) bool { return true })
	if bucketBaseline.Kind != ceph.WatchBaseline || !bucketBaseline.Payload.CaughtUp {
		t.Fatalf("bucket baseline %+v", bucketBaseline)
	}
	checkCommit(before, *baseline.Payload, *bucketBaseline.Payload)
	other, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "unrelated", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	after := readPeriod()
	if after.ID != before.ID || after.RealmEpoch != before.RealmEpoch || after.Master != before.Master || after.Epoch <= before.Epoch {
		t.Fatalf("commit did not retain its period and master while advancing epoch: before=%+v after=%+v", before, after)
	}
	zoneEvents, bucketEvents := zoneWatch.Events(), bucketWatch.Events()
	timer := time.NewTimer(2 * time.Minute)
	defer timer.Stop()
	for zoneEvents != nil || bucketEvents != nil {
		select {
		case _, ok := <-zoneEvents:
			if !ok {
				zoneEvents = nil
			}
		case _, ok := <-bucketEvents:
			if !ok {
				bucketEvents = nil
			}
		case <-timer.C:
			t.Fatal("watches kept running after the same-master commit")
		}
	}
	for name, stop := range map[string]func() error{"zone": zoneWatch.Stop, "bucket": bucketWatch.Stop} {
		if err := stop(); err == nil || !strings.Contains(err.Error(), "committed period changed") {
			t.Fatalf("%s watch ended with %v", name, err)
		}
	}
	refreshSyncWatchEndpoints(t, ctx, link, &source, &destination)
	source.Request(t, ctx, http.MethodHead, "/"+bucket, nil, http.StatusOK)
	zoneNow, err := link.WaitSyncReady(ctx, "destination", "source")
	if err != nil {
		t.Fatal(err)
	}
	bucketNow := harness.WaitOwnedBucketCheckpoint(t, ctx, group, "all")
	checkCommit(after, zoneNow, bucketNow)
	// Both new observations are ready. Only the independently measured
	// version change should prevent a match against the previous baselines.
	oldMetadata := expect.MultisiteMetadataSync{Zone: "destination", Baseline: *baseline.Payload}
	oldBucket := expect.MultisiteBucketSync{Source: "source", Zone: "destination", Baseline: *bucketBaseline.Payload, State: expect.MultisiteBucketSyncCaughtUp}
	metadataResult, err := oldMetadata.Evaluate(zoneNow)
	if err != nil {
		t.Fatal(err)
	}
	bucketResult, err := oldBucket.Evaluate(bucketNow)
	if err != nil {
		t.Fatal(err)
	}
	onlyEpoch := func(d []expect.MultisiteSyncMismatch) bool {
		return len(d) == 1 && d[0].Reason == expect.MultisiteSyncMismatchPeriodEpoch
	}
	if metadataResult.Matched || bucketResult.Matched || !onlyEpoch(metadataResult.Mismatches) || !onlyEpoch(bucketResult.Mismatches) {
		t.Fatalf("expected only the new period epoch: %v, %v", metadataResult, bucketResult)
	}
	waitMultisiteObject(t, ctx, destination, "/"+bucket+"/seed", http.StatusOK, seed)
	t.Logf("same-master period %s epoch %d -> %d ended both watches", before.ID, before.Epoch, after.Epoch)
	checkNativeReloadRecovery(t, ctx, link, other)
}
