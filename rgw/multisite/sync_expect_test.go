package multisite_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

func syncSamples(t *testing.T, epoch uint64) (multisite.SyncStatus, multisite.BucketSyncStatus) {
	t.Helper()
	f, group := multisite.SyncObservationFixture(t, epoch, "")
	zone, err := f.SyncStatus(t.Context(), "destination")
	if err != nil || zone.PeriodEpoch() != epoch || !zone.Metadata.CaughtUp || len(zone.DataSources) != 1 || !zone.DataSources[0].CaughtUp {
		t.Fatalf("zone baseline: %+v %v", zone, err)
	}
	bucket, err := group.BucketSyncStatus(t.Context(), "selected", "source", "destination")
	if err != nil || bucket.PeriodEpoch() != epoch || !bucket.CaughtUp {
		t.Fatalf("bucket baseline: %+v %v", bucket, err)
	}
	return zone, bucket
}

func TestSyncExpectationsPinCapturedCommit(t *testing.T) {
	zone, bucket := syncSamples(t, 3)
	nextZone, nextBucket := syncSamples(t, 4)
	metadata := expect.MultisiteMetadataSync{Zone: "destination", Baseline: zone}
	checkpoint := expect.MultisiteBucketSync{Source: "source", Zone: "destination", Baseline: bucket, State: expect.MultisiteBucketSyncCaughtUp}
	want := []expect.MultisiteSyncMismatch{{Target: "commit", Reason: expect.MultisiteSyncMismatchPeriodEpoch, Want: "3", Observed: "4"}}
	m, err := metadata.Evaluate(nextZone)
	if err != nil || m.Matched || !slices.Equal(m.Mismatches, want) {
		t.Fatalf("later metadata: %v %v", m, err)
	}
	b, err := checkpoint.Evaluate(nextBucket)
	if err != nil || b.Matched || !slices.Equal(b.Mismatches, want) {
		t.Fatalf("later bucket: %v %v", b, err)
	}

	// A failed import may already carry a version. A missing report
	// cannot stand in for a successful comparison.
	nextZone.Metadata = multisite.MetadataSyncStatus{}
	nextBucket.State = ""
	if _, err := metadata.Evaluate(nextZone); err == nil || errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("partial metadata: %v", err)
	}
	if _, err := checkpoint.Evaluate(nextBucket); err == nil || errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("partial bucket: %v", err)
	}
}

func TestMetadataSyncSecondaryAndProgress(t *testing.T) {
	base, _ := syncSamples(t, 1)
	want := expect.MultisiteMetadataSync{Zone: "destination", Baseline: base}
	candidate := base
	candidate.DataSources = nil
	got, err := want.Evaluate(candidate)
	if err != nil || !got.Matched {
		t.Fatalf("metadata-only: %v %v", got, err)
	}
	candidate.DataSources = slices.Clone(base.DataSources)
	candidate.DataSources[0].CaughtUp = false
	candidate.DataSources[0].BehindShards = 1
	got, err = want.Evaluate(candidate)
	if err != nil || !got.Matched {
		t.Fatalf("data lag: %v %v", got, err)
	}
	candidate.DataSources[0].BehindShards = 2
	base.DataSources[0].SourceZone = "changed"
	if got.Observed.DataSources[0].BehindShards != 1 || got.Expectation.Baseline.DataSources[0].SourceZone != "source" {
		t.Fatal("evaluation shares caller storage")
	}
	base.DataSources[0].SourceZone = "source"

	for _, tc := range []struct {
		reason expect.MultisiteSyncMismatchReason
		change func(*multisite.SyncStatus)
	}{
		{expect.MultisiteSyncMismatchRole, func(s *multisite.SyncStatus) {
			s.MetadataMaster = true
			s.Metadata.State = "master"
			s.Metadata.Shards = 0
			s.Metadata.IncrementalShards = 0
		}},
		{expect.MultisiteSyncMismatchZone, func(s *multisite.SyncStatus) { s.Zone = "other" }},
		{expect.MultisiteSyncMismatchZoneID, func(s *multisite.SyncStatus) { s.ZoneID = "another-id" }},
		{expect.MultisiteSyncMismatchRealm, func(s *multisite.SyncStatus) { s.RealmID = "another" }},
		{expect.MultisiteSyncMismatchZonegroup, func(s *multisite.SyncStatus) { s.ZonegroupID = "another" }},
		{expect.MultisiteSyncMismatchPeriod, func(s *multisite.SyncStatus) { s.Metadata.PeriodID = "older"; s.Metadata.CaughtUp = false }},
		{expect.MultisiteSyncMismatchRealmEpoch, func(s *multisite.SyncStatus) { s.Metadata.RealmEpoch++; s.Metadata.CaughtUp = false }},
		{expect.MultisiteSyncMismatchState, func(s *multisite.SyncStatus) { s.Metadata.State = "init"; s.Metadata.CaughtUp = false }},
		{expect.MultisiteSyncMismatchShards, func(s *multisite.SyncStatus) {
			s.Metadata.Shards = 0
			s.Metadata.IncrementalShards = 0
			s.Metadata.CaughtUp = false
		}},
		{expect.MultisiteSyncMismatchIncremental, func(s *multisite.SyncStatus) { s.Metadata.IncrementalShards--; s.Metadata.CaughtUp = false }},
		{expect.MultisiteSyncMismatchCaughtUp, func(s *multisite.SyncStatus) { s.Metadata.CaughtUp = false }},
	} {
		s := base
		tc.change(&s)
		got, err := want.Evaluate(s)
		if err != nil || got.Matched || len(got.Mismatches) == 0 || got.Mismatches[0].Reason != tc.reason {
			t.Errorf("want %s: %v %v", tc.reason, got, err)
		}
	}
}

func TestSyncInvalidRequestAndMalformedSample(t *testing.T) {
	zone, bucket := syncSamples(t, 1)
	metadata := expect.MultisiteMetadataSync{Zone: "destination", Baseline: zone}
	for _, change := range []func(*multisite.SyncStatus){
		func(s *multisite.SyncStatus) { s.RealmID = "" },
		func(s *multisite.SyncStatus) { s.Metadata.State = "" },
		func(s *multisite.SyncStatus) { s.Metadata.IncrementalShards = -1 },
		func(s *multisite.SyncStatus) { s.Metadata.IncrementalShards++ },
		func(s *multisite.SyncStatus) { s.Metadata.IncrementalShards-- }, // still claims caught up
	} {
		s := zone
		change(&s)
		if _, err := metadata.Evaluate(s); err == nil || errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("metadata sample %+v: %v", s, err)
		}
		bad := metadata
		bad.Baseline = s
		if _, err := bad.Evaluate(zone); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("metadata baseline %+v: %v", s, err)
		}
	}
	metadata.Zone = "source"
	if _, err := metadata.Evaluate(zone); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("wrong secondary: %v", err)
	}
	checkpoint := expect.MultisiteBucketSync{Source: "source", Zone: "destination", Baseline: bucket, State: expect.MultisiteBucketSyncBehind}
	for _, change := range []func(*multisite.BucketSyncStatus){
		func(s *multisite.BucketSyncStatus) { s.ZoneID = s.SourceZoneID },
		func(s *multisite.BucketSyncStatus) { s.SourceBucket.ID = "" },
		func(s *multisite.BucketSyncStatus) { s.DestinationBucket.Name = "" },
		func(s *multisite.BucketSyncStatus) { s.RealmEpoch = 0 },
		func(s *multisite.BucketSyncStatus) { s.State = "unknown" },
		func(s *multisite.BucketSyncStatus) { s.BehindShards = -1 },
		func(s *multisite.BucketSyncStatus) { s.BehindShards = s.Shards + 1; s.CaughtUp = false },
		func(s *multisite.BucketSyncStatus) { s.BehindShards = 1 },
		func(s *multisite.BucketSyncStatus) { s.Shards = 0 },
	} {
		s := bucket
		change(&s)
		if _, err := checkpoint.Evaluate(s); err == nil || errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("bucket sample %+v: %v", s, err)
		}
		bad := checkpoint
		bad.Baseline = s
		if _, err := bad.Evaluate(bucket); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("bucket baseline %+v: %v", s, err)
		}
	}
	checkpoint.Source, checkpoint.Zone = checkpoint.Zone, checkpoint.Source
	if _, err := checkpoint.Evaluate(bucket); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("swapped request: %v", err)
	}
	checkpoint.Source, checkpoint.Zone, checkpoint.State = "source", "destination", ""
	if _, err := checkpoint.Evaluate(bucket); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("missing state: %v", err)
	}
}

func TestBucketSyncScope(t *testing.T) {
	_, base := syncSamples(t, 1)
	base.SourceBucket = multisite.SyncBucketIdentity{Tenant: "owner", Name: "input", ID: "source-id"}
	base.DestinationBucket = multisite.SyncBucketIdentity{Name: "output", ID: "dest-id"}
	want := expect.MultisiteBucketSync{Zone: "destination", Source: "source", Baseline: base, State: expect.MultisiteBucketSyncCaughtUp}
	got, err := want.Evaluate(base)
	if err != nil || !got.Matched || got.Observed != base {
		t.Fatalf("translated pair: %v %v", got, err)
	}
	for _, tc := range []struct {
		target string
		reason expect.MultisiteSyncMismatchReason
		change func(*multisite.BucketSyncStatus)
	}{
		{"source", expect.MultisiteSyncMismatchZone, func(s *multisite.BucketSyncStatus) {
			s.Zone, s.SourceZone = s.SourceZone, s.Zone
			s.ZoneID, s.SourceZoneID = s.SourceZoneID, s.ZoneID
			s.SourceBucket, s.DestinationBucket = s.DestinationBucket, s.SourceBucket
		}},
		{"source", expect.MultisiteSyncMismatchZoneID, func(s *multisite.BucketSyncStatus) { s.SourceZoneID = "changed" }},
		{"destination", expect.MultisiteSyncMismatchZoneID, func(s *multisite.BucketSyncStatus) { s.ZoneID = "changed" }},
		{"source", expect.MultisiteSyncMismatchTenant, func(s *multisite.BucketSyncStatus) { s.SourceBucket.Tenant = "" }},
		{"destination", expect.MultisiteSyncMismatchTenant, func(s *multisite.BucketSyncStatus) { s.DestinationBucket.Tenant = "owner" }},
		{"source", expect.MultisiteSyncMismatchBucket, func(s *multisite.BucketSyncStatus) { s.SourceBucket.Name = "other" }},
		{"destination", expect.MultisiteSyncMismatchBucket, func(s *multisite.BucketSyncStatus) { s.DestinationBucket.Name = "other" }},
		{"source", expect.MultisiteSyncMismatchInstance, func(s *multisite.BucketSyncStatus) { s.SourceBucket.ID = "recreated" }},
		{"destination", expect.MultisiteSyncMismatchInstance, func(s *multisite.BucketSyncStatus) { s.DestinationBucket.ID = "recreated" }},
		{"commit", expect.MultisiteSyncMismatchPeriod, func(s *multisite.BucketSyncStatus) { s.PeriodID = "other" }},
		{"commit", expect.MultisiteSyncMismatchRealmEpoch, func(s *multisite.BucketSyncStatus) { s.RealmEpoch++ }},
	} {
		s := base
		tc.change(&s)
		got, err := want.Evaluate(s)
		if err != nil || got.Matched || len(got.Mismatches) == 0 || got.Mismatches[0].Target != tc.target || got.Mismatches[0].Reason != tc.reason {
			t.Errorf("want %s %s: %v %v", tc.target, tc.reason, got, err)
		}
	}
}

func TestBucketSyncProgressAcrossMatchingPipes(t *testing.T) {
	_, base := syncSamples(t, 1)
	const prefix = `{"realm":"realm","zonegroup":"group-id","zone":"dest-id","bucket":"bucket","bucket_instance_id":"bucket-original","sources":[`
	const source = `{"source_zone":"source-id","source_name":"source","source_bucket":"bucket","source_bucket_id":"bucket-original",`
	const lag = source + `"total_shards":4,"behind_shards":[{"shard_id":2}]}`
	const failed = source + `"error":"failed remote comparison"}`
	check := func(s multisite.BucketSyncStatus, match expect.MultisiteBucketSyncState) {
		t.Helper()
		for _, state := range []expect.MultisiteBucketSyncState{expect.MultisiteBucketSyncCaughtUp, expect.MultisiteBucketSyncBehind} {
			want := expect.MultisiteBucketSync{Zone: "destination", Source: "source", Baseline: base, State: state}
			got, err := want.Evaluate(s)
			if err != nil || got.Matched != (state == match) || got.Matched != (len(got.Mismatches) == 0) {
				t.Errorf("%+v want %q: %v %v", s, match, got, err)
			}
		}
	}
	check(base, expect.MultisiteBucketSyncCaughtUp)
	for _, tc := range []struct {
		sources, state string
		behind         int
		match          expect.MultisiteBucketSyncState
	}{
		{lag + "," + lag, "incremental", 1, expect.MultisiteBucketSyncBehind},
		{lag + "," + failed, "error", 1, ""},
		{failed + "," + lag, "error", 1, ""},
		{source + `"status":"init: pending"}`, "init", 0, ""},
		{source + `"status":"full sync: 1 objects completed"}`, "full", 0, ""},
		{source + `"status":"stopped: disabled"}`, "stopped", 0, ""},
		{"", "disabled_or_no_sources", 0, ""},
	} {
		_, group := multisite.SyncObservationFixture(t, 1, prefix+tc.sources+"]}")
		s, err := group.BucketSyncStatus(t.Context(), "selected", "source", "destination")
		if err != nil || s.State != tc.state || s.BehindShards != tc.behind {
			t.Fatalf("decoded %s: %+v %v", tc.sources, s, err)
		}
		check(s, tc.match)
	}
	unknown := base
	unknown.CaughtUp = false
	check(unknown, "")
}
