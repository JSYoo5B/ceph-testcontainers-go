# cephfs/mirror

Connect two filesystems and mirror snapshots of selected directories. Check the destination after the application writes to the source.

[CephFS snapshot mirroring](../../docs/guides/cephfs-mirror.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror)

## Related packages

[`cephfs`](../README.md) · [`cephfs/expect`](../expect/README.md)

## Check a peer's work

`Daemon.PeerCounters` reads what one daemon synchronized for a peer; see
[check a peer's work](../../docs/guides/cephfs-mirror.md#check-a-peers-work).
