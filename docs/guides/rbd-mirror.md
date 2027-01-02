# RBD mirroring

Import `github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror` to connect two
disposable Ceph clusters with native RBD mirroring, so that a test can check
how its application behaves with a replicated image: replication readiness,
failover and failback, split-brain recovery, the loss of a receiver. The
package starts the setup CLI containers and the `rbd-mirror` receiver daemons
and observes their readiness; it does not wrap mirroring commands such as
promote, demote or resync. See
[API purpose and purpose tags](api-purpose.md).

Import it with an alias, because the CephFS family also uses the package name
`mirror`:

```go
import rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
```

## Order of use

1. **Start two clusters** (`rbd.Run`, or `ceph.Run` plus `rbd.InitPool`) with
   the same replicated pool, and create any named namespaces with
   `rbd.CreateNamespace`.
2. **Start the mirror** with `rbdmirror.Run(ctx, img, rbdmirror.WithConfig(cfg))`.
   `img` is the daemon image (the destination's `Images.RBDAux`, or an `all`
   image); `cfg` names `Source`, `Destination`, `Pool` and optionally the
   namespaces, `Scope`, `Mode` and the number of daemons. Replication is one
   way; create a second mirror with the clusters swapped for failback. `Run`
   returns a `*rbdmirror.Container`: it owns the receiver daemon cohort (none
   with `NoInitialDaemons`) and the setup clients. Its embedded
   `testcontainers.Container` is only the initial daemon; use `Daemons` for
   the cohort.
3. **Enable images**: `EnableImage` in image scope (snapshot or journal mode);
   pool scope enrolls journaled images automatically.
4. **Run the SUT** against the source image, and take mirror snapshots
   (`SourceRBD(ctx, "mirror", "image", "snapshot", ...)`) as checkpoints in
   snapshot mode.
5. **Observe and verify**: `WaitReceiverReady` (daemons discovered the pool and
   agree on a leader), `WaitReplayReady` / `ImageStatus` (an owned receiver
   replays the image), then compare the destination data; readiness never
   proves that a write arrived. `SnapshotCopy` reports whether one
   [mirror snapshot](#mirror-snapshot-checkpoints) was copied. `WatchReceivers` and `WatchImage` report the
   changes of the same observations while a fault runs.
   [`rbd/expect`](rbd-expect.md) evaluates one captured observation
   against a stated cohort or replay. `BindNamespace` observes extra namespace
   pairs.
   `Daemon.Remove`, `AddDaemon`, `Daemon.InterruptPeerLink` and `RebootstrapPeer`
   change the receiving side for HA and recovery scenarios.
6. **Clean up**: register the clusters' cleanup first and the mirror's after,
   so the mirror is terminated first; terminate a non-nil `*Container` even after
   an error.

```go
facts, err := ceph.FactsOf(destination)
if err != nil {
	t.Fatal(err)
}
link, err := rbdmirror.Run(ctx, facts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
}))
testcontainers.CleanupContainer(t, link)
if err != nil {
	t.Fatal(err)
}
if _, err := link.WaitReceiverReady(ctx); err != nil {
	t.Fatal(err)
}
```

## Watching receivers and image replay

To react to the receiving side while the SUT runs, `link.WatchReceivers(ctx,
cfg, names...)` polls the same observation as `ReceiverStatus`, and
`link.WatchImage(ctx, cfg, "volume")` the same as `ImageStatus`; a bound
`Namespace` has both methods for its scope. Each sends changes on one channel,
5 seconds apart by default. The baseline pins what `WaitReceiverReady` or
`WaitReplayReady` pins: the cohort with its original containers, or the
source and destination image identities. Receive it before you stop a
receiver or interrupt its peer link. A stopped member, a new native instance
of the same container, a moved leader and a moved image replay are events; a
replaced daemon, image or policy and a terminated mirror or cluster end the
watch. A gap keeps the partial report. Neither watch proves that a write or
checkpoint arrived: compare the destination data. The lifecycle that every
Watch shares (baseline, gaps, overflow and `Stop`) is in
[watching state](contexts-and-cleanup.md#watching-state).

## Mirror snapshot checkpoints

To check that a particular mirror snapshot reached the destination, keep the
ID that `rbd mirror image snapshot` prints on the source and read its identity
once with `link.SnapshotCheckpoint(ctx, "volume", id)`. After the outage or
restart, `link.SnapshotCopy(ctx, checkpoint)` reports the destination's copy:
its own snapshot ID (`LocalID`) and the native completion flag.
[`expect.MirrorSnapshot`](rbd-expect.md#mirror-snapshot-completion) evaluates it.

- Snapshot IDs are local to each image. The copy is found by the source mirror
  UUID and source snapshot ID stored with it, never by an equal number, the
  newest entry or a timestamp.
- Both reads need snapshot mode, an enrolled destination image, a primary
  source and a non-primary destination, and both clusters must answer. They
  cover the link's configured namespace pair, not one bound with
  `BindNamespace`. No receiver has to run.
- After the checkpoint, a replaced image, enrolled or not, and a destination
  whose mirroring was disabled are errors that `IsObservationGuard` reports.
  Stop polling on them.
- `rbd-mirror` removes a completed copy after a later one supersedes it, so an
  absent copy does not show whether it ever completed.
- A receiver that restarts continues a copy that already holds objects. It
  deletes one that holds none, unless it is the image's first, and creates
  another with a new `LocalID`.
- A complete copy can hold wrong bytes. A receiver that continues a copy skips
  one object (Ceph Tracker 83225, present in every supported release), which
  keeps the previous snapshot's bytes under a completion flag of true. Compare
  the bytes with a client. A later snapshot that rewrites the object repairs it.
- `rbd snap ls --all` prints `demoted` for both demoted forms. A demoted
  snapshot is refused as a checkpoint and never counts as a copy.
- The native fields are the same on Ceph 17 through 21. Before Ceph 20 the
  fixture reads the source mirror UUID from the pool's `rbd_mirroring` object.

## Journal polling timing

On a journal receiver of a [measured patch](daemon-timing.md#rechecking-a-profile), opt in at construction:

```go
rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
	Mode:   rbdmirror.ModeJournal,
	Timing: rbdmirror.TimingProfile{JournalPolling: true},
})
```

An unqualified daemon release returns an error matching `ceph.ErrNotImplemented`.
The `*ceph.OperationError` identifies the daemon in `Target` and the observed
release in `Version`. An unreadable version does not establish that the release
is unsupported.

The profile sets `rbd_mirror_journal_poll_age` to one second as an argument of the
mirror's owned daemons before replay instances start. Default fixtures keep
native timing. Snapshot replay is notification-driven and outside the
profile. A journal player captures its wait interval; a
central configuration change cannot be assumed to retime an existing player.
The condition ends when the owned daemon terminates and does not persist in the
cluster configuration database. The qualification tests record update latency
for fresh replay instances. They assert receiver configuration and replicated
bytes; elapsed time is descriptive and carries no performance guarantee.
A partial mirror returned with an error still
needs termination.

Initial enrollment, periodic discovery (pool peer refresh and image state
checks), leader heartbeats, failure detection, scheduled snapshots and replay
delay remain distinct. Readiness alone does not establish replication of an
acknowledged write: compare actual destination data. See
[Fixture daemon timing](daemon-timing.md) for what every
timing profile shares.

## Check work on a receiving image

Use `Container.ImageCounters` after `WaitReplayReady`. What it can read depends
on the admin socket of the receiver:

- **With `counter schema`** (Reef and later), the receiver registers one labeled
  row per image in `rbd_mirror_journal_image` or `rbd_mirror_snapshot_image`.
  The lookup matches the destination pool, namespace (including the empty
  default) and image. `Daemon.Counters` returns all rows with their schema.
- **Without it** (Quincy), `ImageCounters` reads the perf collection named after
  the image. It rejects pointer-suffixed duplicates and leaves timestamps and
  last-sync fields nil. `Daemon.Counters` returns `ceph.ErrNotImplemented` for
  per-image groups.

A missing row fails the read. Nil fields are unavailable, while a pointer to
zero records a measured zero.

For journal replay, inspect entries, bytes and latency count and sum. For a
mirror snapshot, take an explicit checkpoint after the write and inspect the
snapshot count, bytes and sync time count and sum. Times are seconds. Last sync
bytes and duration refer to one event. Remote and local timestamps are Unix
seconds. Verify the destination bytes independently.

Compare cumulative totals only for a continuous replay session. Check both
image IDs and the global ID, daemon, instance, container and process. Start over
after a reset, reassignment or interruption that could have recreated the
replayer. The native labels omit the replayer generation, so even rising totals
cannot exclude a reset.

```go
before, err := mirror.ImageCounters(ctx, "disk")
if err != nil {
	t.Fatal(err)
}
// ... write to the source, take a checkpoint and wait for its copy ...
after, err := mirror.ImageCounters(ctx, "disk")
if err != nil {
	t.Fatal(err)
}
if after.ContainerID != before.ContainerID || after.StartedAt != before.StartedAt {
	before = after // another process: the earlier totals say nothing about it
}
```

## Concepts and limits

- The mirror owns its setup clients and daemons, not the clusters. `Terminate`
  leaves the mirroring policies, peers and Cephx users in the clusters.
- `Run` never silently reconfigures existing state: a different scope, remote
  namespace or site name is an error. Site names are cluster-wide. Typed
  methods check the policies captured at setup; do not race them with native
  changes from other clients.
- Replication is asynchronous and there is no automatic failover; split-brain
  recovery discards the losing side. Pool scope supports journal mode only.
- Both clusters must use the same network mode; `InterruptPeerLink` needs
  bridge mode. Two clusters plus daemons need noticeably more memory; in a small
  Docker VM run multi-cluster tests one at a time.
- Ceph 19 (Squid) lacks remote namespace mapping in `rbd-mirror`, `cls_rbd`
  and `librbd`. For different source and destination namespaces,
  `Run` fails with `ceph.ErrUnsupported`, which is the contract to assert there.
  Squid's `rbd mirror pool info` prints no `mirror_uuid` or `remote_namespace`,
  and its Python `rbd` binding has no `Group.id()` or `get_snap_info()`.
  The examples select Tentacle explicitly.
- On official Tentacle 20.2.0 to 20.2.2 images on arm64, `rbd-mirror` exits with
  139 and no log line, so `Run` fails. Build the test with
  [`ceph_bug_76967`](bug-compatibility.md#ceph_bug_76967), or use a later patch.
- Common pitfalls: wait until the source lists the destination as a transmit
  peer before taking snapshot checkpoints you rely on; retry a non-forced
  `promote` until a demotion has propagated; name the survivors when waiting
  for receivers while one is stopped.

The receiver belongs to the destination even when it joins the source bridge.
See [replication and site faults](regional-zones.md#replication-and-site-faults) for placement and recovery.

## Related guides

- Native `rbd mirror` commands and the setup clients:
  [Native commands](native-commands.md#rbd-mirror-setup-clients);
  multi-cluster faults: [Fault injection](fault-injection.md);
  [Releases and images](releases-and-images.md);
  [Errors](errors.md#unsupported-features).
