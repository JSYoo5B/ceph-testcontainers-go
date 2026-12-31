# rbd/mirror

Connect two clusters with snapshot or journal mirroring. Observe the receivers and image replay as the test changes the source.

[RBD mirroring](../../docs/guides/rbd-mirror.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror)

## Check work on a receiving image

Use `Container.ImageCounters` after `WaitReplayReady`. Squid, Tentacle and
Umbrella register per-image rows in `rbd_mirror_journal_image` or
`rbd_mirror_snapshot_image` on the assigned receiver. The lookup matches
the destination pool, namespace (including the empty default) and image.
Use `Daemon.Counters` to inspect all labeled rows and their schema.
On Quincy, only `ImageCounters` selects a named collection. It rejects
pointer-suffixed duplicates and leaves timestamps and last-sync fields nil.
A missing row fails the read. Nil fields are unavailable, while a pointer
to zero records a measured zero.

For journal replay, inspect entries, bytes and latency count and sum.
For a mirror snapshot, take an explicit checkpoint after the write and
inspect the snapshot count, bytes and sync time count and sum. Times are
seconds. Last sync bytes and duration refer to one event. Remote and local
timestamps are Unix seconds. Verify the destination bytes independently.

Compare cumulative totals only for a continuous replay session. Check both
image IDs and global ID, daemon, instance, container and process. Start over
after a reset, reassignment or interruption that could have recreated the
replayer. The native labels omit replayer generation. Even rising totals
cannot exclude a reset. See the [receiver restart example](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror#example-Container.ImageCounters).

## Check one mirror snapshot

`Container.SnapshotCheckpoint` identifies a source mirror snapshot and
`Container.SnapshotCopy` reports whether the destination finished copying it.
Keep the checkpoint across outages and retries. See
[mirror snapshot checkpoints](../../docs/guides/rbd-mirror.md#mirror-snapshot-checkpoints).

## Related packages

[`rbd`](../README.md)
