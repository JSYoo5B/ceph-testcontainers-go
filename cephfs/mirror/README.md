# cephfs/mirror

Connect two filesystems and mirror snapshots of selected directories. Check the destination after the application writes to the source.

[CephFS snapshot mirroring](../../docs/guides/cephfs-mirror.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror)

## Related packages

[`cephfs`](../README.md) · [`cephfs/expect`](../expect/README.md)

## Check a peer's work

Choose a handle from `Daemons` and pass the owned UUID from `PeerIDs` to
`daemon.PeerCounters(ctx, peerID)`.
Squid, Tentacle and Umbrella expose `cephfs_mirror_peers` through
`counter dump` and `counter schema` on the mirror admin socket.
The Quincy daemon keeps no such counters: `PeerCounters` returns `ceph.ErrUnsupported`.
The labels identify the source filesystem by ID and name and the remote
site and filesystem by name. The UUID comes from the checked policy and
daemon session. A missing or ambiguous match is an error.
Use `daemon.Counters(ctx, "cephfs_mirror_peers")` for the labeled rows and schema.

`snaps_synced`, `snaps_deleted`, `snaps_renamed` and `sync_failures` count
events across this daemon's directories for the peer.
`sync_bytes` counts bytes of files copied and `avg_sync_time` supplies a
sample count and summed seconds when present.
The replayer uses whole-second timestamps, so even a successful sync can add zero seconds.
A stalled sync can report zero failures. A rise cannot identify retries of
one snapshot. Check `WaitSnapshotSynced` and read the destination separately.

Keep a baseline per daemon and peer generation. Discard it on rebootstrap,
process or session change, replayer recreation or reset. A decrease can
reveal a reset, but two samples cannot rule out a reset followed by more work.
Directory reassignment moves future contributions between daemons.
