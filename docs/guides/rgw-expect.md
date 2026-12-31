# Checking gateway state

Import `github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect` alongside `rgw`,
`rgw/multisite` or `rgw/notification` when a test wants a precise verdict on a
storage accounting, multisite sync or notification queue observation it already
captured, with an explanation of each mismatch. Gateways need nothing from this
package to run, and a test that only runs or observes them can ignore it. The
three packages do not import it, so a test that uses only them does not
depend on it. It imports them for the observation types.
See [API purpose and purpose tags](api-purpose.md) for where
this fits.

Every expectation has one `Evaluate` method that reads only its arguments: no
query, stats synchronization, wait, retry or `testing.T`. A mismatch is a
result, listed in a deterministic order and summarized by `String` with a
bounded number of entries. An error means there is no verdict: an invalid
expectation is `ceph.ErrInvalidRequest`, and a malformed observation is an
error of its own, never a mismatch. The result copies what it evaluated, so
its diagnostics describe that observation even after the caller reuses the
input. Polling, retries and assertion failures stay with the test.

## Storage accounting

`expect.UserUsage` states what one `rgw.UserUsage` observation, from
`User.Usage`, must report. `UserID` selects the user, `Tenant` is compared
when set, and `Scope` says whose counters they are: `UsageScopeUser` for an
ordinary user, who is its own owner, or `UsageScopeAccount` for a user of an
account, whose `OwnerID` is the account ID. Two users of one account
therefore state the same `OwnerID` with their own `UserID`, and a wrong owner
or scope is a mismatch even when the counters match. `Objects` and
`SizeBytes` are always compared, so zero objects and zero bytes are
expectations of their own. `SizeBytes` is the native logical size; the
rounded accounting size (`SizeActualBytes`) is not compared.

```golang
// Native accounting is asynchronous: synchronize the stats first.
if _, err := gateway.Admin(ctx, "user", "stats", "--uid", user.ID(), "--sync-stats"); err != nil {
	t.Fatal(err)
}
usage, err := user.Usage(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := expect.UserUsage{UserID: user.ID(), Scope: expect.UsageScopeUser, Objects: 4, SizeBytes: 4096}.Evaluate(usage)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // usage of user tc-user want scope=user owner=tc-user objects=4 size=4096: objects: want 4, observed 3; size: want 4096, observed 3072
}
```

A match proves only what that one stats read reported. Quota enforcement and
object content are separate assertions.

### One bucket

`expect.BucketAccounting` states what one category of `rgw.BucketStats` must report for the bucket instance the test selected.
Read the identity once, before the operation under test and outside the polling loop.

```golang
before, err := user.BucketStats(ctx, "invoices")
if err != nil {
	t.Fatal(err)
}
want := expect.BucketAccounting{Baseline: before.Identity, Category: rgw.BucketCategoryObjects, Objects: 1, SizeBytes: 47}
// Have the SUT write one 47-byte object here.
for {
	stats, err := user.BucketStats(ctx, "invoices")
	if err != nil {
		t.Fatal(err)
	}
	result, err := want.Evaluate(stats)
	if err != nil {
		t.Fatal(err)
	}
	if result.Matched {
		break
	}
	if result.Observed != want.Baseline {
		t.Fatal(result) // another bucket: more waiting cannot help
	}
	select {
	case <-ctx.Done():
		t.Fatal(result)
	case <-time.After(time.Second):
	}
}
```

The whole identity is compared before any counter, including the tenant, owner, zone and bucket instance.
A bucket that was deleted and recreated under the same name, or one of the same name in another tenant, therefore never matches, even with equal counters.
When the identity differs, that is all the result reports.

A category that RGW does not report, a counter it omits and an explicit zero are three different results.
A bucket that was never written can report no category at all, so it does not meet an expectation of zero objects.
`SizeBytes` is the logical size, as in `UserUsage`.
Read the objects through S3 to check their content.

## Pending notifications

`expect.PendingNotifications` states which events one sampled `notification.QueueSnapshot` must hold.
Its baseline is the topic identity from an earlier snapshot, so a topic of the same name with another tenant, ARN, owner or queue does not match.

```golang
topic := notification.Topic{Name: "orders"}
before, err := notification.Queue(ctx, gateway, topic, notification.Sample{MaxEntries: 10})
if err != nil {
	t.Fatal(err)
}
// Stop the receiver, write a.pdf twice to the versioned bucket and keep the
// version ID that each PUT returned.
write := func(version string) expect.PendingEvent {
	return expect.PendingEvent{Bucket: "invoices", ConfigurationID: "queued", EventName: "ObjectCreated:Put", Key: "a.pdf", VersionID: version}
}
want := expect.PendingNotifications{Baseline: before.Topic, Events: []expect.PendingEvent{write(first), write(second)}}
snapshot, err := notification.Queue(ctx, gateway, topic, notification.Sample{MaxEntries: 10})
if err != nil {
	t.Fatal(err)
}
result, err := want.Evaluate(snapshot)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result)
}
```

Bucket, rule, event name and key must match in the same entry.
Each expected event needs an entry of its own, so two writes of one key must differ in the version ID, event ID or sequencer.
`Evaluate` refuses events that a single entry could satisfy.
`PendingNotificationMatch.Entries` counts the entries that show one event. RGW can queue an event more than once, so a count above one is no evidence of another write.

The mismatch reason says what kind of evidence is missing:

| Reason | Meaning |
| --- | --- |
| `no-sample` | The snapshot was taken without a sample. Before Reef 18.2.5 RGW cannot provide one. |
| `empty-sample` | The sample was read and has no entries. |
| `not-in-sample` | The sample has only other events. |
| `identity-missing` | An entry could be the event but omits a field that the expectation sets. |

A sample is the first part of the queue, so an event that is not in it may still be pending.
Check what the receiver logged separately: a pending event is not a delivered one, and an event that left the queue may have expired.
See [persistent notification queues](rgw-notification.md) for the observation itself.

## Multisite data sync

`expect.MultisiteDataSync` states what one `multisite.SyncStatus` observation,
from `Fixture.SyncStatus`, `WaitSyncReady` or a `WatchSync` event, must
report for one directional data sync stream: the data that `Zone`, the zone
the status was read in, syncs from `Source`. `MultisiteDataSyncCaughtUp`
requires the stream's caught-up verdict. `MultisiteDataSyncBehind` requires a
stream that is not caught up and has a positive number of shards behind its
source's log: a stream that is only not caught up, such as one in full sync,
is not evidence of a backlog. An observation read in another zone, as when
the direction is swapped, and one that lists no stream from `Source` are
mismatches of their own; a stream without an identified source is a
malformed observation.

Each zone reports only what it receives, so a lag in one direction and none
in the other are two expectations evaluated against the two zones'
observations:

```golang
statusB, err := fixture.SyncStatus(ctx, "b")
if err != nil {
	t.Fatal(err)
}
fromA, err := expect.MultisiteDataSync{Zone: "b", Source: "a", State: expect.MultisiteDataSyncBehind}.Evaluate(statusB)
if err != nil {
	t.Fatal(err)
}
statusA, err := fixture.SyncStatus(ctx, "a")
if err != nil {
	t.Fatal(err)
}
fromB, err := expect.MultisiteDataSync{Zone: "a", Source: "b", State: expect.MultisiteDataSyncCaughtUp}.Evaluate(statusA)
if err != nil {
	t.Fatal(err)
}
if !fromA.Matched || !fromB.Matched {
	t.Fatal(fromA, fromB) // data sync of zone b from a want behind (observed 128 shards: 128 incremental, 0 full, 0 behind, 0 recovering): caught-up: want false, observed true; behind-shards: want >0, observed 0
}
```

The two reads are taken one after the other, so they cannot establish an atomic state of both zones.
Use `MultisiteMetadataSync` to check metadata separately.
Compare the S3 payloads to verify object replication.

## Check a secondary and a bucket pair across a disruption

Keep the successful observation itself as the baseline.
Copying its exported fields or round-tripping it through JSON loses the private epoch returned by `PeriodEpoch()`.
A same-master commit can advance that epoch while the period ID and realm epoch stay fixed.
Both expectations compare the captured version, realm, zonegroup and native zone identity before checking progress.

Check the error on every read and wait, including the baseline.
A failed read may already contain the period epoch, and a failed wait can return an earlier complete observation.
Neither is fresh evidence.
For either watch, check that the events channel is open and use only a successful event's non-nil `Payload`.
A gap says nothing about progress.

### Metadata before writing

Keep a baseline for the intended secondary and compare it with a fresh read after creating a bucket on the master.

```golang
before, err := fixture.WaitSyncReady(ctx, "b")
if err != nil {
	t.Fatal(err)
}
want := expect.MultisiteMetadataSync{Zone: "b", Baseline: before}
// Create the bucket on the metadata master here.
current, err := fixture.WaitSyncReady(ctx, "b")
if err != nil {
	t.Fatal(err)
}
result, err := want.Evaluate(current)
if err != nil || !result.Matched {
	t.Fatal(result, err)
}
```

A metadata master can report caught up with zero shards.
The secondary must report its own committed period ID and realm epoch, state `sync`, a positive set of entirely incremental shards and a positive native verdict.
The same check works on a combined `SyncStatus` while a data peer lags.
A false verdict alone cannot identify a backlog.
Use the client to check the bucket, its properties, retention rules and enforcement separately.

### Bucket lag and recovery

Select the direction explicitly and keep both bucket instances from the original checkpoint.
Stop the receiving gateway after capturing `before`, then write objects at the source.

```golang
before, err := group.WaitBucketSyncReady(ctx, "selected", "a", "b")
if err != nil {
	t.Fatal(err)
}
want := expect.MultisiteBucketSync{
	Source: "a", Zone: "b", Baseline: before, State: expect.MultisiteBucketSyncBehind,
}
// Stop the receiver and write at the source here.
sample, err := group.BucketSyncStatus(ctx, "selected", "a", "b")
if err != nil {
	t.Fatal(err)
}
lag, err := want.Evaluate(sample)
if err != nil || !lag.Matched {
	t.Fatal(lag, err)
}
// Restart the receiver before waiting for recovery.
after, err := group.WaitBucketSyncReady(ctx, "selected", "a", "b")
if err != nil {
	t.Fatal(err)
}
want.State = expect.MultisiteBucketSyncCaughtUp
recovery, err := want.Evaluate(after)
if err != nil || !recovery.Matched {
	t.Fatal(recovery, err)
}
```

Each endpoint keeps its own tenant, name and native instance, including translated bucket names.
Both conditions require incremental sync with a positive shard count.
Lag requires a positive number of behind shards without a catch-up verdict.
Recovery requires zero behind shards and a positive verdict.
RGW counts distinct behind shards across matching comparisons, so a source error can coexist with lag and prevents either match.
Bucket policy can change within a committed period.
Verify the selected pipe and filter separately, and compare destination bytes through S3.
