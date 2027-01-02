# rbd/mirror

Connect two clusters with snapshot or journal mirroring. Observe the receivers and image replay as the test changes the source.

[RBD mirroring](../../docs/guides/rbd-mirror.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror)

## Check work on a receiving image

`Container.ImageCounters` reads the replay counters of one image; see
[check work on a receiving image](../../docs/guides/rbd-mirror.md#check-work-on-a-receiving-image).

## Check one mirror snapshot

`Container.SnapshotCheckpoint` identifies a source mirror snapshot and
`Container.SnapshotCopy` reports whether the destination finished copying it.
Keep the checkpoint across outages and retries. See
[mirror snapshot checkpoints](../../docs/guides/rbd-mirror.md#mirror-snapshot-checkpoints).

## Related packages

[`rbd`](../README.md)
