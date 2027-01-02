package multisite

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/moby/moby/api/pkg/stdcopy"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const rgwReadyBucketStatus = `{"realm":"realm","zonegroup":"group-id","zone":"dest-id","bucket":"bucket","bucket_instance_id":"bucket-original","sources":[{"source_zone":"source-id","source_name":"source","source_bucket":"bucket","source_bucket_id":"bucket-original","total_shards":1,"behind_shards":[]}]}`

func newRGWSyncBucketStatusFixture(t *testing.T) (*Fixture, *rgwSyncCLI, *SyncGroup) {
	t.Helper()
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{Bucket: "bucket"}, SyncGroupConfig{ID: "checkpoint", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "selected", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "selected/"}); err != nil {
		t.Fatal(err)
	}
	cli.bucketStatusOutput = rgwReadyBucketStatus
	return f, cli, g
}

func TestRGWBucketSyncStatusUsesOwnedPipeInstancesAndRemoteCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cli, g := newRGWSyncBucketStatusFixture(t)
		status, err := g.WaitBucketSyncReady(t.Context(), "selected", "source", "destination")
		if err != nil || !status.CaughtUp || status.State != "incremental" || status.Shards != 1 || status.PeriodID != "period-original" || status.SourceBucket.ID != "bucket-original" || status.DestinationBucket.ID != "bucket-original" {
			t.Fatalf("exact bucket checkpoint rejected: %+v %v", status, err)
		}
		var native []string
		for _, args := range cli.calls {
			if syncTestCommand(args, "bucket", "sync", "status") {
				native = args
			}
		}
		if syncTestFlag(native, "--bucket-id") != "bucket-original" || syncTestFlag(native, "--source-bucket-id") != "bucket-original" || syncTestFlag(native, "--source-zone") != "source-id" || syncTestFlag(native, "--source-zone-id") != "" || syncTestFlag(native, "--zone-id") != "dest-id" {
			t.Fatal("checkpoint used a guessed bucket or native zone")
		}
		cli.bucketStatusOutput = strings.Replace(rgwReadyBucketStatus, `"behind_shards":[]`, `"behind_shards":[{"shard_id":0,"shard_marker":"secret-marker"}]`, 1)
		status, err = g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
		if err != nil || status.CaughtUp || status.BehindShards != 1 || strings.Contains(status.State, "secret-marker") {
			t.Fatalf("native bucket lag was ignored or exposed: %+v %v", status, err)
		}
		// End the wait at its second read, after it read the lagging status
		// once, not after a fixed time: the checkpoint lookup before the first
		// read can outlast any short deadline on a loaded machine.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		reads := 0
		cli.cancelOnBucketStatus = func() {
			if reads++; reads == 2 {
				cancel()
			}
		}
		status, err = g.WaitBucketSyncReady(ctx, "selected", "source", "destination")
		if !errors.Is(err, context.Canceled) || status.CaughtUp || status.BehindShards != 1 || strings.Contains(err.Error(), "secret-marker") {
			t.Fatalf("bounded waiter accepted lag or exposed markers: %+v %v", status, err)
		}
	})
}

func TestRGWBucketSyncDecoderRefusesDisabledFullAndExitZeroErrors(t *testing.T) {
	want := BucketSyncStatus{RealmID: "realm", ZonegroupID: "group-id", SourceZone: "source", SourceZoneID: "source-id", ZoneID: "dest-id", SourceBucket: SyncBucketIdentity{Name: "bucket", ID: "bucket-original"}, DestinationBucket: SyncBucketIdentity{Name: "bucket", ID: "bucket-original"}}
	for _, test := range []struct{ replace, with, state string }{
		{`"total_shards":1,"behind_shards":[]`, `"error":"failed remote log secret-marker"`, "error"},
		{`"total_shards":1,"behind_shards":[]`, `"status":"init: bucket sync has not started"`, "init"},
		{`"total_shards":1,"behind_shards":[]`, `"status":"stopped: bucket sync is disabled"`, "stopped"},
		{`"total_shards":1,"behind_shards":[]`, `"status":"full sync: 9 objects completed"`, "full"},
		{`"sources":`, `"error":"Sync is disabled for bucket bucket or bucket has no sync sources","sources":`, "disabled_or_no_sources"},
	} {
		status, err := decodeBucketSyncStatus([]byte(strings.Replace(rgwReadyBucketStatus, test.replace, test.with, 1)), want)
		if err != nil || status.CaughtUp || status.State != test.state || strings.Contains(status.State, "secret-marker") {
			t.Fatalf("non-ready native result accepted/exposed: %+v %v", status, err)
		}
	}
	for _, change := range []struct{ before, after string }{
		{`"zone":"dest-id"`, `"zone":"foreign"`},
		{`"source_zone":"source-id"`, `"source_zone":"foreign"`},
		{`"source_bucket_id":"bucket-original"`, `"source_bucket_id":"new-instance"`},
		{`"bucket_instance_id":"bucket-original"`, `"bucket_instance_id":"new-instance"`},
		{`"total_shards":1,`, ""},
		{`"behind_shards":[]`, `"behind_shards":[{"shard_id":0},{"shard_id":0}]`},
	} {
		if _, err := decodeBucketSyncStatus([]byte(strings.Replace(rgwReadyBucketStatus, change.before, change.after, 1)), want); err == nil {
			t.Fatal("foreign identity or incomplete shard comparison accepted")
		}
	}
}

func TestRGWBucketCheckpointRejectsStaleUnownedAndUnpublishedInputs(t *testing.T) {
	_, cli, g := newRGWSyncBucketStatusFixture(t)
	for _, request := range []struct {
		group              *SyncGroup
		pipe, source, dest string
	}{
		{&SyncGroup{}, "selected", "source", "destination"},
		{g, "foreign", "source", "destination"},
		{g, "selected", "destination", "source"},
		{g, "selected", "source", "source"},
	} {
		if _, err := request.group.BucketSyncStatus(t.Context(), request.pipe, request.source, request.dest); err == nil {
			t.Fatal("unowned or wrong-direction checkpoint accepted")
		}
	}
	cli.bucketID = "recreated"
	before := len(cli.calls)
	if _, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination"); err == nil {
		t.Fatal("recreated bucket name substituted into captured checkpoint")
	}
	for _, args := range cli.calls[before:] {
		if syncTestCommand(args, "bucket", "sync", "status") {
			t.Fatal("stale checkpoint reached native comparison")
		}
	}
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "unpublished", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "selected", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination"); err == nil {
		t.Fatal("unpublished global policy accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before = len(cli.calls)
	if _, err := g.WaitBucketSyncReady(ctx, "selected", "source", "destination"); !errors.Is(err, context.Canceled) || len(cli.calls) != before {
		t.Fatal("cancelled checkpoint invoked native commands")
	}
}

func TestRGWBucketCheckpointRejectsRemoteFailureStderr(t *testing.T) {
	_, cli, g := newRGWSyncBucketStatusFixture(t)
	cli.stderrOutput = "ERROR: remote comparison failed secret-marker"
	status, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
	if err == nil || status.CaughtUp || strings.Contains(err.Error(), "secret-marker") {
		t.Fatal("ready JSON hid stderr remote error or exposed native marker")
	}
}

func TestRGWBucketCheckpointRetainsTranslatedTenantInstanceSelectors(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.additionalBuckets = map[string]string{"tenant-a/input": "source-instance", "tenant-a/output": "destination-instance"}
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "translated", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	source, destination := &SyncBucketSelector{Name: "input", Tenant: "tenant-a"}, &SyncBucketSelector{Name: "output", Tenant: "tenant-a"}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "selected", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: source, DestinationBucket: destination}); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	source.Name, destination.Tenant = "mutated", "different-tenant"
	cli.bucketStatusOutput = `{"realm":"realm","zonegroup":"group-id","zone":"dest-id","bucket":"output","bucket_instance_id":"destination-instance","sources":[{"source_zone":"source-id","source_name":"source","source_bucket":"input","source_bucket_id":"source-instance","total_shards":2,"behind_shards":[]}]}`
	status, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
	if err != nil || !status.CaughtUp || status.SourceBucket != (SyncBucketIdentity{Name: "input", Tenant: "tenant-a", ID: "source-instance"}) || status.DestinationBucket != (SyncBucketIdentity{Name: "output", Tenant: "tenant-a", ID: "destination-instance"}) {
		t.Fatalf("private translated checkpoint changed: %+v %v", status, err)
	}
	var native []string
	for _, args := range cli.calls {
		if syncTestCommand(args, "bucket", "sync", "status") {
			native = args
		}
	}
	if syncTestFlag(native, "--bucket") != "tenant-a/output" || syncTestFlag(native, "--source-tenant") != "tenant-a" || syncTestFlag(native, "--source-bucket-id") != "source-instance" || syncTestFlag(native, "--tenant") != "" {
		t.Fatal("tenant checkpoint lost its native namespace/source instance")
	}
	cli.additionalBuckets["tenant-a/input"] = "replacement-source"
	before := len(cli.calls)
	if _, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination"); err == nil {
		t.Fatal("translated source recreation accepted")
	}
	for _, args := range cli.calls[before:] {
		if syncTestCommand(args, "bucket", "sync", "status") {
			t.Fatal("stale translated source reached native comparison")
		}
	}
}

func TestRGWBucketCheckpointRequiresEveryMatchingPipeComparison(t *testing.T) {
	want := BucketSyncStatus{RealmID: "realm", ZonegroupID: "group-id", SourceZone: "source", SourceZoneID: "source-id", ZoneID: "dest-id", SourceBucket: SyncBucketIdentity{Name: "bucket", ID: "bucket-original"}, DestinationBucket: SyncBucketIdentity{Name: "bucket", ID: "bucket-original"}}
	native, err := syncJSON([]byte(rgwReadyBucketStatus))
	if err != nil {
		t.Fatal(err)
	}
	source := native["sources"].([]any)[0].(map[string]any)
	native["sources"] = []any{source, syncJSONClone(source)}
	data, _ := json.Marshal(native)
	status, err := decodeBucketSyncStatus(data, want)
	if err != nil || !status.CaughtUp || status.Shards != 1 {
		t.Fatalf("native shared-endpoint multi-pipe checkpoint rejected: %+v %v", status, err)
	}
	other := native["sources"].([]any)[1].(map[string]any)
	other["behind_shards"] = []any{map[string]any{"shard_id": 0, "shard_marker": "redacted-marker"}}
	data, _ = json.Marshal(native)
	status, err = decodeBucketSyncStatus(data, want)
	if err != nil || status.CaughtUp || status.BehindShards != 1 {
		t.Fatal("one lagging pipe comparison was ignored")
	}
	other["error"] = "failed remote comparison secret-marker"
	data, _ = json.Marshal(native)
	status, err = decodeBucketSyncStatus(data, want)
	if err != nil || status.CaughtUp || status.State != "error" {
		t.Fatal("one remote error hid behind another ready pipe")
	}
	delete(other, "error")
	other["source_bucket_id"] = "foreign"
	data, _ = json.Marshal(native)
	if status, err = decodeBucketSyncStatus(data, want); err == nil || status.CaughtUp {
		t.Fatal("another ready comparison hid a foreign source instance")
	}
}

func TestRGWBucketCheckpointRefusesOldNonMasterSourcePeriod(t *testing.T) {
	_, cli, g := newRGWSyncBucketStatusFixture(t)
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "reverse", SourceZones: []string{"destination"}, DestinationZones: []string{"source"}}); err != nil {
		t.Fatal(err)
	}
	stale := syncJSONClone(cli.current)
	stale["id"] = "old-source-period"
	cli.periodByZone = map[string]map[string]any{"dest-id": stale}
	before := len(cli.calls)
	status, err := g.BucketSyncStatus(t.Context(), "reverse", "destination", "source")
	if err == nil || status.CaughtUp {
		t.Fatal("old source period accepted under current destination policy")
	}
	for _, args := range cli.calls[before:] {
		if syncTestCommand(args, "bucket", "sync", "status") {
			t.Fatal("old source endpoint reached native bucket comparison")
		}
	}
}

func TestRGWBucketCheckpointCancellationDuringReadyNativeRead(t *testing.T) {
	_, cli, g := newRGWSyncBucketStatusFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cli.cancelOnBucketStatus = cancel
	status, err := g.WaitBucketSyncReady(ctx, "selected", "source", "destination")
	if !errors.Is(err, context.Canceled) || status.CaughtUp {
		t.Fatal("ready native response completed after cancellation")
	}
}

func TestRGWSyncObserversBoundMutexQueueTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cli, g := newRGWSyncBucketStatusFixture(t)
		f.topologyMu.Lock()
		defer f.topologyMu.Unlock()
		before := len(cli.calls)
		for _, observe := range []func(context.Context) error{
			func(ctx context.Context) error { _, err := f.SyncStatus(ctx, "destination"); return err },
			func(ctx context.Context) error { _, err := f.WaitSyncReady(ctx, "destination", "source"); return err },
			func(ctx context.Context) error {
				_, err := g.BucketSyncStatus(ctx, "selected", "source", "destination")
				return err
			},
			func(ctx context.Context) error {
				_, err := g.WaitBucketSyncReady(ctx, "selected", "source", "destination")
				return err
			},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			started := time.Now()
			err := observe(ctx)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > time.Second || len(cli.calls) != before {
				t.Fatal("observer deadline excluded time queued behind topology lock")
			}
		}
	})
}

func TestRGWBucketCheckpointRechecksCommittedPolicyOnEveryPoll(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.additionalBuckets = map[string]string{"input": "source-instance", "output": "destination-instance"}
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "published", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "selected", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &SyncBucketSelector{Name: "input"}, DestinationBucket: &SyncBucketSelector{Name: "output"}}); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := g.bucketCheckpoint(t.Context(), "selected", "source", "destination")
	if err != nil {
		t.Fatal(err)
	}
	currentGroup := syncPeriodGroups(cli.current)[0]
	currentGroup["sync_policy"] = syncPolicyReplace(currentGroup["sync_policy"].(map[string]any), g.ID(), nil)
	before := len(cli.calls)
	status, err := f.syncBucketStatus(t.Context(), checkpoint)
	if err == nil || status.CaughtUp {
		t.Fatal("another imported committed policy substituted a different pipe's checkpoint")
	}
	for _, args := range cli.calls[before:] {
		if syncTestCommand(args, "bucket", "sync", "status") {
			t.Fatal("unpublished captured pipe reached native comparison on retry")
		}
	}
}

func TestRGWBucketCheckpointRequiresCommittedPeriodIdentity(t *testing.T) {
	for _, change := range []func(map[string]any){
		func(period map[string]any) { period["id"] = "" },
		func(period map[string]any) { period["id"] = "realm:staging" },
		func(period map[string]any) { period["realm_epoch"] = json.Number("0") },
	} {
		_, cli, g := newRGWSyncBucketStatusFixture(t)
		change(cli.current)
		before := len(cli.calls)
		status, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
		if err == nil || status.CaughtUp {
			t.Fatal("malformed or staging period accepted as a committed bucket checkpoint")
		}
		for _, args := range cli.calls[before:] {
			if syncTestCommand(args, "bucket", "sync", "status") {
				t.Fatal("malformed period reached native bucket comparison")
			}
		}
	}
}

// Captured from radosgw-admin 19.2.5 bucket sync status --format json.
const rgwCeph19CaughtUpBucketStatus = `          realm d2484e25-beaa-431a-b502-87e20b5e2b6b (tc-owned-sync)
      zonegroup 9a5a8270-5063-4939-b98f-bdfc695bb920 (us-east-1)
           zone 0feb8c61-bf5a-4e99-b353-89f6b5ed66eb (destination)
         bucket :tc-owned-selected[58f79b15-516c-44e9-a2e2-4d1d2e4ca541.4420.1])
   current time 2026-10-10T16:42:26Z

    source zone 58f79b15-516c-44e9-a2e2-4d1d2e4ca541 (source)
  source bucket :tc-owned-selected[58f79b15-516c-44e9-a2e2-4d1d2e4ca541.4420.1])
                incremental sync on 11 shards
                bucket is caught up with source

`

// The destination's client prints the status, so its release selects the
// decoder, whatever the cluster and the gateway run.
func TestRGWBucketSyncStatusFollowsTheReleaseOfTheClient(t *testing.T) {
	text := strings.NewReplacer("d2484e25-beaa-431a-b502-87e20b5e2b6b", "realm", "9a5a8270-5063-4939-b98f-bdfc695bb920", "group-id",
		"0feb8c61-bf5a-4e99-b353-89f6b5ed66eb", "dest-id", "58f79b15-516c-44e9-a2e2-4d1d2e4ca541.4420.1", "bucket-original",
		"58f79b15-516c-44e9-a2e2-4d1d2e4ca541", "source-id", "tc-owned-selected", "bucket").Replace(rgwCeph19CaughtUpBucketStatus)
	for _, tc := range []struct{ client, other, output string }{{"19.2.8", "20.2.6", text}, {"20.2.6", "19.2.8", rgwReadyBucketStatus}} {
		f, cli, g := newRGWSyncBucketStatusFixture(t)
		testhelper.TestSetCephVersion(f.realm.config.Source, tc.other)
		testhelper.TestSetCephVersion(f.realm.config.Destination, tc.other)
		// The fixture's own pipe creation read the release before.
		f.clientReleases = gwbase.Releases{}
		cli.release, cli.releaseReads, cli.bucketStatusOutput = tc.client, 0, tc.output
		for range 2 {
			if status, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination"); err != nil || !status.CaughtUp {
				t.Fatalf("a %s client in %s clusters: %+v, %v", tc.client, tc.other, status, err)
			}
		}
		if cli.releaseReads != 1 {
			t.Fatalf("%d release reads of one client", cli.releaseReads)
		}
	}
}

func TestRGWBucketSyncCeph19TextMatchesJSONDecoder(t *testing.T) {
	bucket := SyncBucketIdentity{Name: "tc-owned-selected", ID: "58f79b15-516c-44e9-a2e2-4d1d2e4ca541.4420.1"}
	want := BucketSyncStatus{RealmID: "d2484e25-beaa-431a-b502-87e20b5e2b6b", ZonegroupID: "9a5a8270-5063-4939-b98f-bdfc695bb920", SourceZone: "source", SourceZoneID: "58f79b15-516c-44e9-a2e2-4d1d2e4ca541", ZoneID: "0feb8c61-bf5a-4e99-b353-89f6b5ed66eb", SourceBucket: bucket, DestinationBucket: bucket}
	decode := func(text string) (BucketSyncStatus, error) {
		data, err := legacyBucketSyncStatusJSON([]byte(text), want)
		if err != nil {
			return BucketSyncStatus{}, err
		}
		return decodeBucketSyncStatus(data, want)
	}
	status, err := decode(rgwCeph19CaughtUpBucketStatus)
	if err != nil || !status.CaughtUp || status.State != "incremental" || status.Shards != 11 || status.BehindShards != 0 {
		t.Fatalf("Ceph 19 caught-up text rejected: %+v %v", status, err)
	}
	// Quincy 17.2.8 compared all 11 shards with only three in incremental sync.
	quincy := strings.Replace(rgwCeph19CaughtUpBucketStatus, "incremental sync on 11 shards", "full sync: 0/11 shards\n                incremental sync: 3/11 shards", 1)
	if status, err := decode(quincy); err != nil || !status.CaughtUp || status.Shards != 11 {
		t.Fatalf("Quincy marker comparison rejected: %+v %v", status, err)
	}
	for _, change := range []struct{ from, to string }{
		{"0/11", "1/11"}, {"0/11", "0/10"}, {"3/11", "12/11"}, {"3/11", "x/11"}, {"bucket is caught up with source", ""}, {"bucket is caught up with source", "bucket is behind on 1 shards\n behind shards: [4]"},
	} {
		if status, err := decode(strings.Replace(quincy, change.from, change.to, 1)); err == nil && status.CaughtUp {
			t.Fatalf("Quincy accepted %q", change.to)
		}
	}
	behind := strings.Replace(rgwCeph19CaughtUpBucketStatus, "bucket is caught up with source", "bucket is behind on 2 shards\n                behind shards: [3,7]", 1)
	if status, err := decode(behind); err != nil || status.CaughtUp || status.BehindShards != 2 {
		t.Fatalf("Ceph 19 lag ignored: %+v %v", status, err)
	}
	for _, state := range []string{"init", "stopped", "full"} {
		line := map[string]string{"init": "init: bucket sync has not started", "stopped": "stopped: bucket sync is disabled", "full": "full sync: 9 objects completed"}[state]
		text := strings.Replace(rgwCeph19CaughtUpBucketStatus, "incremental sync on 11 shards\n                bucket is caught up with source", line, 1)
		if status, err := decode(text); err != nil || status.CaughtUp || status.State != state {
			t.Fatalf("Ceph 19 %s state accepted: %+v %v", state, status, err)
		}
	}
	for _, change := range []struct{ before, after string }{
		{"zone 0feb8c61", "zone 1feb8c61"},
		{"bucket :tc-owned-selected[58f79b15-516c-44e9-a2e2-4d1d2e4ca541.4420.1])\n   current", "bucket :tc-owned-selected[new-instance])\n   current"},
		{"source bucket :tc-owned-selected", "source bucket tenant:tc-owned-selected"},
		{"bucket is caught up with source", "bucket is behind on 2 shards\n                behind shards: [3]"},
		{"bucket is caught up with source", "unexpected native line"},
	} {
		if status, err := decode(strings.Replace(rgwCeph19CaughtUpBucketStatus, change.before, change.after, 1)); err == nil && status.CaughtUp {
			t.Fatalf("Ceph 19 foreign or malformed text accepted after %q", change.after)
		}
	}
}

// rgwSegfaultStderr is the start of the fatal signal report that Ceph's
// signal handler writes for a radosgw-admin killed by SIGSEGV.
const rgwSegfaultStderr = `*** Caught signal (Segmentation fault) **
 in thread 7f0a1b2c3d40 thread_name:radosgw-admin
 ceph version 20.2.5 (0123456789abcdef0123456789abcdef01234567) tentacle (stable - RelWithDebInfo)
 1: /lib64/libc.so.6(+0x3fb30) [0x7f0a1d4bab30]
 2: (RGWBucketPipeSyncStatusManager::remote_info()+0x2a) [0x55d1c0a1b2c3]
 3: main()
`

// rgwCrashingCLI is the sync fake whose command with the leading words crash
// dies of SIGSEGV with exit 139, as a crashed radosgw-admin does.
type rgwCrashingCLI struct {
	*rgwSyncCLI
	crash []string
}

func (c *rgwCrashingCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	if !syncTestCommand(args, c.crash...) {
		return c.rgwSyncCLI.Exec(ctx, args, opts...)
	}
	var stream bytes.Buffer
	header := [8]byte{byte(stdcopy.Stderr)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(rgwSegfaultStderr)))
	stream.Write(header[:])
	stream.WriteString(rgwSegfaultStderr)
	return 139, &stream, nil
}

// A radosgw-admin that dies of a signal in a sync observation or write says
// which command it was and reports the signal, thread and frames.
func TestRGWSyncCommandFailureNamesCommandAndSignal(t *testing.T) {
	f, cli, g := newRGWSyncBucketStatusFixture(t)
	crashing := &rgwCrashingCLI{rgwSyncCLI: cli}
	f.realm.sourceClient, f.realm.destinationClient = crashing, crashing
	for _, zone := range f.zoneStates() {
		zone.client = crashing
	}
	const signal = "radosgw-admin exited 139; radosgw-admin reported fatal signal Segmentation fault in thread radosgw-admin, backtrace libc.so.6(+0x3fb30) < RGWBucketPipeSyncStatusManager::remote_info+0x2a < main"
	for _, c := range []struct {
		crash []string
		call  func() error
		want  string
	}{
		{[]string{"bucket", "sync", "status"}, func() error {
			_, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
			return err
		}, "RGW native command (bucket sync status): " + signal},
		{[]string{"period", "get"}, func() error {
			_, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
			return err
		}, "RGW native command (period get): " + signal},
		{[]string{"sync", "group", "pipe", "modify"}, func() error {
			return g.SetPipePrefix(t.Context(), "selected", "reports/")
		}, "RGW sync policy command (sync group pipe modify): " + signal},
	} {
		crashing.crash = c.crash
		err := c.call()
		var failure *ceph.NativeFailure
		if err == nil || !strings.Contains(err.Error(), c.want) || !errors.As(err, &failure) || failure.ExitCode != 139 {
			t.Errorf("%v crash: got %v, want %q", c.crash, err, c.want)
		}
	}
}

// rgwStdoutFailingCLI is the sync fake whose command with the leading words
// fail exits 2 with a JSON result on standard output that holds errno-like
// text, and nothing on standard error.
type rgwStdoutFailingCLI struct {
	*rgwSyncCLI
	fail []string
}

const rgwErrnoLikeStdout = `{"bucket":"stdout payload (2) No such file or directory"}`

func (c *rgwStdoutFailingCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	if !syncTestCommand(args, c.fail...) {
		return c.rgwSyncCLI.Exec(ctx, args, opts...)
	}
	var stream bytes.Buffer
	header := [8]byte{byte(stdcopy.Stdout)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(rgwErrnoLikeStdout)))
	stream.Write(header[:])
	stream.WriteString(rgwErrnoLikeStdout)
	return 2, &stream, nil
}

// A sync observation or write that exits nonzero with nothing on standard
// error takes no errno from errno-like text in its standard output.
func TestRGWSyncCommandFailureTakesNoErrnoFromStdout(t *testing.T) {
	f, cli, g := newRGWSyncBucketStatusFixture(t)
	failing := &rgwStdoutFailingCLI{rgwSyncCLI: cli}
	f.realm.sourceClient, f.realm.destinationClient = failing, failing
	for _, zone := range f.zoneStates() {
		zone.client = failing
	}
	for _, c := range []struct {
		fail []string
		call func() error
		want string
	}{
		{[]string{"bucket", "stats"}, func() error {
			_, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
			return err
		}, "RGW native command (bucket stats): radosgw-admin exited 2"},
		{[]string{"bucket", "sync", "status"}, func() error {
			_, err := g.BucketSyncStatus(t.Context(), "selected", "source", "destination")
			return err
		}, "RGW native command (bucket sync status): radosgw-admin exited 2"},
		{[]string{"sync", "group", "pipe", "modify"}, func() error {
			return g.SetPipePrefix(t.Context(), "selected", "reports/")
		}, "RGW sync policy command (sync group pipe modify): radosgw-admin exited 2"},
	} {
		failing.fail = c.fail
		err := c.call()
		var failure *ceph.NativeFailure
		switch {
		case err == nil || !strings.Contains(err.Error(), c.want) || !errors.As(err, &failure) || failure.ExitCode != 2:
			t.Errorf("%v: got %v, want %q", c.fail, err, c.want)
		case failure.Errno != "" || errors.Is(err, fs.ErrNotExist) || strings.Contains(err.Error(), "ENOENT"):
			t.Errorf("%v: errno taken from standard output: %v (errno %q)", c.fail, err, failure.Errno)
		case bucketStatsAbsent(err) || strings.Contains(err.Error(), "stdout payload"):
			t.Errorf("%v: absent or output in %v", c.fail, err)
		}
	}
}

func TestNativeCommandName(t *testing.T) {
	for want, args := range map[string][]string{
		"bucket sync status":     {"bucket", "sync", "status", "--bucket", "b", "--source-zone", "z"},
		"period get":             {"period", "get"},
		"metadata get":           {"metadata", "get", "bucket.instance:b:id"},
		"sync group pipe modify": {"sync", "group", "pipe", "modify", "--group-id", "g"},
		"":                       {"--format", "json"},
	} {
		if got := nativeCommandName(args); got != want {
			t.Errorf("%v: got %q, want %q", args, got, want)
		}
	}
}
