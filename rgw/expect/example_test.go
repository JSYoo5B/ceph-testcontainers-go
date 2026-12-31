package expect_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// A second root user of an account must report the account's aggregate, not
// its own: the evaluation names the scope and owner even though the counters
// match.
func ExampleUserUsage_Evaluate() {
	observed := rgw.UserUsage{
		UserID: "account_tenant$tc-account-root-1", Tenant: "account_tenant", Scope: "user", OwnerID: "account_tenant$tc-account-root-1",
		NumObjects: 1, SizeBytes: 47, SizeActualBytes: 4096,
	}
	want := expect.UserUsage{
		UserID: "account_tenant$tc-account-root-1", Scope: expect.UsageScopeAccount, OwnerID: "RGW11111111111111111",
		Objects: 1, SizeBytes: 47,
	}
	result, err := want.Evaluate(observed)
	if err != nil {
		panic(err) // invalid expectation or malformed observation: no verdict
	}
	fmt.Println(result.Matched)
	fmt.Println(result)
	// Output:
	// false
	// usage of user account_tenant$tc-account-root-1 want scope=account owner=RGW11111111111111111 objects=1 size=47: scope: want account, observed user; owner: want RGW11111111111111111, observed account_tenant$tc-account-root-1
}

// While zone b cannot read from zone a, b's stream from a must be behind and
// a's stream from b caught up. Each direction is evaluated against the
// observation of its receiving zone; here a has not caught up with b either.
func ExampleMultisiteDataSync_Evaluate() {
	b := multisite.SyncStatus{Zone: "b", ZoneID: "zone-b", DataSources: []multisite.DataSyncStatus{
		{SourceZone: "a", SourceZoneID: "zone-a", Syncing: true, Shards: 128, IncrementalShards: 128, BehindShards: 3},
	}}
	a := multisite.SyncStatus{Zone: "a", ZoneID: "zone-a", DataSources: []multisite.DataSyncStatus{
		{SourceZone: "b", SourceZoneID: "zone-b", Syncing: true, Shards: 128, IncrementalShards: 128, BehindShards: 1},
	}}
	for _, check := range []struct {
		want     expect.MultisiteDataSync
		observed multisite.SyncStatus
	}{
		{expect.MultisiteDataSync{Zone: "b", Source: "a", State: expect.MultisiteDataSyncBehind}, b},
		{expect.MultisiteDataSync{Zone: "a", Source: "b", State: expect.MultisiteDataSyncCaughtUp}, a},
	} {
		result, err := check.want.Evaluate(check.observed)
		if err != nil {
			panic(err)
		}
		fmt.Println(result)
	}
	// Output:
	// data sync of zone b from a want behind (observed 128 shards: 128 incremental, 0 full, 3 behind, 0 recovering): match
	// data sync of zone a from b want caught-up (observed 128 shards: 128 incremental, 0 full, 1 behind, 0 recovering): caught-up: want true, observed false; behind-shards: want 0, observed 1
}

// A wait for data can time out with an earlier sample whose metadata was
// current. Return the wait error before evaluating the secondary. Keep the
// actual baseline value, since exported fields alone lose the period epoch.
func ExampleMultisiteMetadataSync_Evaluate() {
	check := func(baseline, sample multisite.SyncStatus, waitErr error) (bool, error) {
		if waitErr != nil {
			return false, waitErr
		}
		want := expect.MultisiteMetadataSync{Zone: "b", Baseline: baseline}
		result, err := want.Evaluate(sample)
		return result.Matched, err
	}
	fields := multisite.SyncStatus{
		RealmID: "realm", ZonegroupID: "group", Zone: "b", ZoneID: "zone-b", PeriodID: "period", RealmEpoch: 1,
		Metadata: multisite.MetadataSyncStatus{State: "sync", PeriodID: "period", RealmEpoch: 1, Shards: 2, IncrementalShards: 2, CaughtUp: true},
	}
	matched, err := check(fields, fields, context.DeadlineExceeded)
	fmt.Println(matched, err)
	matched, err = check(fields, fields, nil)
	fmt.Println(matched, errors.Is(err, ceph.ErrInvalidRequest))
	// Output:
	// false context deadline exceeded
	// false true
}

// A watch gap has no checkpoint. Only a successful payload can show that the
// original pair has fallen behind.
func ExampleMultisiteBucketSync_Evaluate() {
	check := func(baseline multisite.BucketSyncStatus, event multisite.BucketSyncWatchEvent) (bool, error) {
		if event.Err != nil {
			return false, event.Err
		}
		if event.Payload == nil {
			return false, errors.New("no checkpoint")
		}
		want := expect.MultisiteBucketSync{Zone: "b", Source: "a", Baseline: baseline, State: expect.MultisiteBucketSyncBehind}
		result, err := want.Evaluate(*event.Payload)
		return result.Matched, err
	}
	gap := multisite.BucketSyncWatchEvent{Kind: ceph.WatchGap, Err: context.DeadlineExceeded}
	fmt.Println(check(multisite.BucketSyncStatus{}, gap))
	// Output:
	// false context deadline exceeded
}
