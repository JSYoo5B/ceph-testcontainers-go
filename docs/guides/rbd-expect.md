# Checking RBD state

Import `github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect` alongside
`rbd` or `rbd/mirror` when a test wants a precise verdict on an image client,
receiver, image replay or mirror snapshot observation it already captured,
with an explanation of each mismatch. An image or a link needs nothing from this package, and a
test that only observes an image or runs, observes or watches a link can
ignore it. Neither `rbd` nor `rbd/mirror` imports it, so a test that uses only
them does not depend on it. It imports both for the observation types. See
[API purpose and purpose tags](api-purpose.md) for where
this fits.

Every expectation has one `Evaluate` method that reads only its arguments: no
query, wait, retry or `testing.T`. A mismatch is a result, listed in a
deterministic order and summarized by `String` with a bounded number of
entries. An error means there is no verdict: an invalid expectation is
`ceph.ErrInvalidRequest`, and a malformed observation is an error of its own,
never a mismatch. The result copies what it evaluated, so its diagnostics
describe that observation even after the caller reuses the input. Polling,
retries and assertion failures stay with the test. A match never proves that a
write arrived: compare the destination data separately.

## Image clients

`expect.ImageClients` states what one `rbd.ImageClients` observation must
report for an image's managed exclusive lock and watchers. `Lock` requires
the lock held or free (advisory locks are not read), `Owner` names the entity
that must hold it, `OwnerWatches` requires the holder's address among
the watchers, and `OwnerWatchInstance` requires the one watch that the lock
names. `Departed` lists addresses, such as a former owner's, that must
no longer watch, and `Unwatched` requires no watcher at all. Clients the
expectation does not name are not compared, and a wrong owner suppresses its
watch comparison.

The watcher and lock lists come from separate native reads, so during a
handoff an observation can name the new owner before its watch appears. An
`owner-watch` mismatch is then a possible observed state; the test decides
whether to read again.

Two image handles on one client connection watch at the same address with
different cookies. `OwnerWatches` compares only the address, so after one
handle hands the lock to the other, the former handle's watch still satisfies
it. Use `OwnerWatchInstance` when a test releases an image and reopens it
through another handle. It requires one watcher record with the lock's full
address and the cookie in the managed lock ID (`auto <watch cookie>`), and
with the locker's client ID when the locker is `client.<number>`, the form
that librbd and the kernel client report. An advisory lock with an ID of that
spelling is not a managed lock and never qualifies. A mismatch is
`owner-watch-instance` and lists the wanted and the observed watches. Watchers
without a cookie, or two with one address and cookie, are a malformed
observation for this check only.

A matching observation can still combine two moments, because its two lists
are two reads. It proves neither that a former owner is fenced nor that the
new one can write: check the blocklist and write through the client.

```golang
status, err := rbd.ImageClients(ctx, cluster, pool, "", image)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := expect.ImageClients{
	Lock: expect.ExclusiveLockHeld, Owner: "client.4102", OwnerWatchInstance: true, Departed: []string{former.Address},
}.Evaluate(*status)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // image clients want lock=held owner=client.4102 owner-watch-instance departed=[10.0.0.1:0/1001]: departed: 10.0.0.1:0/1001 still watches
}
```

## Receiver cohort

`expect.Receivers` states what selected owned receivers must report in one
`ReceiverStatus` observation, from `ReceiverStatus`, `WaitReceiverReady` or a
`WatchReceivers` event. Each `ReceiverDaemon` is running (the process runs,
reports the pool running and has discovered the namespace mapping) or
stopped. A `Baseline` from an earlier observation pins the container, so a
same-name replacement does not pass, and `NewInstance` requires a native
instance other than the baseline's, as after a same-container restart. `Leader`
names the daemon that must claim its own instance as leader and whose instance
every selected running receiver must report as leader, `Ready` requires the
observation's own verdict and lists each daemon problem that prevents it, and
`Exact` refuses unselected cohort members and foreign instances.

A foreign instance is one that the observation could not attribute to a daemon
of the fixture. It can belong to another fixture, but also to an owned daemon
whose instance was never read, because the daemon stopped earlier or because
its read failed or timed out. A foreign mismatch alone therefore does not prove
that a second fixture is present.

An observation of named daemons has only those in `ExpectedDaemons` and
`Daemons`, while `Instances` lists every member that their leader reports, the
fixture's other daemons included. `Exact` checks `ExpectedDaemons` and the
foreign instances, not `Instances`, so pass it an observation without names to
check the whole cohort.

```golang
baseline, err := link.WaitReceiverReady(ctx)
if err != nil {
	t.Fatal(err)
}
// ... stop leader, let the survivor take over, start leader again ...
want := expect.Receivers{
	Select: []expect.ReceiverDaemon{{Name: leader, Baseline: baseline.Daemons[leader], Running: true, NewInstance: true}},
	Ready:  true,
}
status, err := link.ReceiverStatus(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(status)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // receivers [a(new instance)] ready in cohort [a b]: a instance: want other than 4101, observed 4101
}
```

Unlike `WaitReceiverReady`, which waits for one readiness verdict, an
expectation also states non-ready conditions, such as a survivor that leads
while the stopped member stays in the cohort.

## Image replay

`expect.MirrorImage` states what one `ImageStatus` observation, from `ImageStatus`,
`WaitReplayReady` or a `WatchImage` event, must report for an image. `Select`
names the image and its namespaces; an earlier observation as `Select` also
pins the mode and the global, source and destination image IDs, so a
re-created image of the same name does not pass. `Replaying` requires an
owned receiver to replay the source-primary, destination-secondary pair
(`ReplayReady`, native `up+replaying`, both sides enabled); false requires only
that `ReplayReady` is false, which allows a stale native report. `Daemon` names
the receiver that must replay the image, and `NewInstance` requires a
receiving instance other than the selected one.

```golang
result, err := expect.MirrorImage{Select: initial, Replaying: true, NewInstance: true}.Evaluate(restarted)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // image volumes/:/volume want replaying=true new instance: instance: want other than 4101, observed 4101
}
```

## Mirror snapshot completion

`expect.MirrorSnapshot` states whether the destination's copy of one source
mirror snapshot is complete. A healthy receiver, a newer last-sync time or
another completed snapshot does not answer that. The source snapshot is read
once with `SnapshotCheckpoint` and kept; every retry passes the same value to
`SnapshotCopy`, which finds the copy by the source mirror UUID and source
snapshot ID that the destination recorded with it. See
[mirror snapshot checkpoints](rbd-mirror.md#mirror-snapshot-checkpoints) for
the observation and its limits.

```golang
out, err := link.SourceRBD(ctx, "mirror", "image", "snapshot", "volumes/volume")
if err != nil {
	t.Fatal(err)
}
var id uint64
if _, err := fmt.Sscanf(string(out), "Snapshot ID: %d", &id); err != nil {
	t.Fatal(err)
}
checkpoint, err := link.SnapshotCheckpoint(ctx, "volume", id)
if err != nil {
	t.Fatal(err)
}
// ... interrupt and restore replication; then, on every poll:
observed, err := link.SnapshotCopy(ctx, checkpoint)
if err != nil {
	t.Fatal(err) // a failed read is never a missing copy
}
result, err := expect.MirrorSnapshot{Checkpoint: checkpoint, Complete: true}.Evaluate(observed)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Log(result) // mirror snapshot volumes/:/volume@7 want complete: incomplete of source snapshot 7: want complete, observed incomplete
}
```

`Complete` false requires a copy that is reported incomplete. Set `LocalID` to
the `LocalID` of an earlier observation to require the same copy after a
receiver restart. One reason is reported at a time:

| Reason | Meaning |
| --- | --- |
| `checkpoint` | The observation is about another source snapshot or image pair. |
| `missing` | The destination lists no copy now. It may not have started, or it was completed and removed. |
| `copy` | The copy is not the one that `LocalID` pins. |
| `evidence` | The copy has no completion flag, or none was found while some mirror snapshots could not be identified. |
| `incomplete`, `complete` | The copy is reported in the other state. |

A match proves only the reported state. Read the destination's bytes with a
client, and do not take completion as permission to promote.
