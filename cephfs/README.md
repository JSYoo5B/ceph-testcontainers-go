# cephfs

Start a filesystem and its MDS daemons. Give a client access to the filesystem and observe rank changes during failover.

```go
// Error handling and cleanup omitted for brevity.
var cluster *cephfs.Container
cluster, err = cephfs.Run(ctx, image)

var filesystems []*cephfs.Filesystem
filesystems = cephfs.Filesystems(cluster.Container)
```

[CephFS filesystems](../docs/guides/cephfs.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/cephfs)

## Related packages

[`cephfs/subvolume`](subvolume/README.md) · [`cephfs/kernelmount`](kernelmount/README.md) · [`cephfs/mirror`](mirror/README.md) · [`cephfs/quiesce`](quiesce/README.md) · [`cephfs/session`](session/README.md) · [`cephfs/snapschedule`](snapschedule/README.md) · [`cephfs/expect`](expect/README.md)
