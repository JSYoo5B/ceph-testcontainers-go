# RBD pools and clients

Import `github.com/JSYoo5B/ceph-testcontainers-go/rbd` to give an application
that uses RBD (librbd, go-ceph, the `rbd` CLI) a disposable Ceph cluster with
the server side its integration test needs: initialized pools, namespaces,
observation of image watchers and locks, backup transport between clusters and
the immutable object cache. Image operations themselves (create, clone,
snapshot, trash, migration, encryption, locks) belong to the client under test
and are not wrapped; the filesystem mode of [`rbd/krbd`](rbd-krbd.md)
creates or clones only the one image that it prepares for a file-based
system under test. See
[API purpose and purpose tags](api-purpose.md).

```
go get github.com/JSYoo5B/ceph-testcontainers-go/rbd
```

## Order of use

1. **Start a cluster** with `rbd.Run(ctx, img, opts...)`. It is a
   `ceph` cluster (MON, MGR, two OSDs by default) with an initialized pool
   named `rbd` by default. `rbd.WithPools` replaces that selection, and
   `rbd.WithPools()` selects no RBD pools. On a cluster started by
   `ceph.Run` or another service package, prepare a pool with `rbd.InitPool`.
   Call `ceph.Observe(cluster.Container)` and its `WaitForClean` before the
   first client I/O.
2. **Prepare the resources** the scenario needs: `rbd.CreateNamespace` for
   tenant isolation, `ceph.Container.CreateClient` for least-privilege
   identities (`profile rbd`, `profile rbd-read-only`),
   `rbd.StartImmutableObjectCache` in a client container for parent caching.
3. **Hand the cluster to the SUT**: run the application in a container
   attached with `cluster.WithClient()` or `client.WithIdentity()`, which
   provides `ceph.conf` and a keyring. Clients reach OSDs directly, so in the
   default bridge mode they must run in such a container.
4. **Observe and verify**: `rbd.ImageClients` (watchers, lock owners),
   `rbd.ListNamespaces`, `ImmutableObjectCacheLease.Status`, the `ceph`
   observation APIs, or `rbd.ExportBackup` / `rbd.RestoreBackup` to move an
   image to another cluster and check it there. A failed or canceled restore
   can leave a partly restored image; see [Failed restores](#failed-restores).
5. **Clean up**: terminate the cluster (`testcontainers.CleanupContainer`);
   namespaces and images go with it. Restore leases such as the immutable object
   cache before removing the caller-owned container they run in.

```golang
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := rbd.Run(ctx, image)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster.Container)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
app, err := testcontainers.Run(ctx, appImage, cluster.WithClient())
testcontainers.CleanupContainer(t, app)
if err != nil {
	t.Fatal(err)
}
// The application in app uses /etc/ceph/ceph.conf and the pool "rbd".
```

## Follow an image across service operations

Call `rbd.PinImage(ctx, cluster.Container, pool, namespace, name)` before
asking the service to remove an image. Keep the returned pin. On a successful
`pin.Membership(ctx)`, interpret the three fields independently.

| Field | What to check |
| --- | --- |
| `ActiveName` | A nonempty name different from the captured name means the original ID was renamed. |
| `TrashName` | The original ID remains in trash when this is nonempty. Decide whether your deletion policy allows that. |
| `OccupantID` | Compare a nonempty ID with `pin.Identity().ImageID` to catch name reuse. |

An older trash entry with the same name does not count against this ID.
Empty active and trash names mean neither directory showed the original.
They say nothing about reclaimed bytes. The short active list and the
all-sources trash list must agree with the directory keys. Before the first
trash entry, Quincy up to 17.2.7 and Reef up to 18.2.4 have no trash object.
With an empty trash list, that is an empty trash and a valid answer. A failed
listing, a missing active directory or a listed trash record without its key
gives no answer. Only the original and the occupant need header lookups.

For a clone, capture `source.Snapshot(ctx, "base")` **before** the service
runs. Pin the child after creation. Require a successful `child.Head(ctx)`
with a non-nil parent equal by value to the captured snapshot. This compares
the FSID, numeric pool and snapshot IDs, namespace, image ID and names.
After flatten, require another successful read on the same pin with a nil
parent. A replacement with identical bytes fails the pin check. Older child
snapshots can still depend on the source.

The CLI can omit a parent when resolution fails and reports the snapshot by
name. The observation checks the child header's parent key and head overlap
against the CLI and the active source snapshot. Trashed or inaccessible
parents, inconsistent names or IDs, unknown parent encodings and incomplete
records give errors. Parentless heads need no lookup of the old source.
Only format 2 images and user snapshots are supported. See the
[working example](../../rbd/examples_test.go).

These reads grant no ownership and take no client lock. Keep the namespace
stable, since it has no generation ID. A change between reads can escape
detection, particularly if reversed. Use the empty string for the default
namespace. Each operation uses the startup timeout or the caller's earlier
deadline and refuses truncated output (4 MiB per stream).

## Watch an exclusive lock handover

Start `rbd.WatchImageClients(ctx, cluster.Container, ceph.WatchConfig{}, "rbd", "", imageName)` before the first write.
Read the buffered baseline, run the writers and evaluate each complete status with [rbd/expect](rbd-expect.md).
A failed lock read produces a gap with no status, even if the watchers were readable.
Check the result of `Stop` before fixture cleanup as described in [Watching state](contexts-and-cleanup.md#watching-state).

The watch binds the cluster FSID, pool ID, namespace and format 2 image ID.
It ends on confirmed loss or replacement, including reuse of the same name.
A format 1 image lacks a stable ID.
A poll reads watchers and locks separately, so it can straddle a handover or miss a short transition.
`OwnerWatches` matches addresses and several handles can share one connection.
`OwnerWatchInstance` also compares the managed lock's watch cookie. Independently verify writes and fencing before concluding which client can write.

## Concepts and limits

- Everything in [`ceph`](cluster.md) applies to the returned cluster:
  clients and Cephx, pools, configuration, health, faults and topology changes.
  Mirroring between two clusters is in [`rbd/mirror`](rbd-mirror.md).
  Pure evaluations of `rbd.ImageClients` lock and watcher observations and of
  the mirror receiver, image replay and mirror snapshot observations are in
  [`rbd/expect`](rbd-expect.md).
- Images: the example's Tentacle aggregate supplies every role. With an
  explicit image set, essential supplies the daemons, client the ordinary
  `rbd` commands, and rbd-aux the immutable object cache and mirroring; see
  [Releases and images](releases-and-images.md).
- No kernel RBD, `rbd-nbd` or `/dev/mapper`: containers run unprivileged with no
  host block devices. Use [`rbd/krbd`](rbd-krbd.md) for a kernel RBD mapping,
  optionally with a mounted ext4, XFS or Btrfs filesystem. Native clients on the test host need host network mode
  on a Linux Docker host; see [Host network](host-network.md).
- The immutable object cache tests atomic no-replace renames in private
  reservations on both the cache and socket filesystems before launching its
  daemon. An unsupported filesystem returns `ceph.ErrEnvironmentUnavailable`.
  [`ceph/preflight`](ceph-preflight.md) with
  `CapabilityImmutableObjectCache` runs the same reservation at the default
  paths of a container without extra mounts before the cluster starts; a
  path you mount is another filesystem, which only Start checks.
  If another writer replaces the cache directory, its ownership marker or a
  published socket during Restore, Restore returns the displaced entry to a
  vacant name. If the name is occupied or the transfer was interrupted before
  its identity was recorded, the error identifies the retained entry.
- Namespaces have no generation identity: do not delete and re-create a
  namespace that a descriptor still refers to. Incremental restore checks the
  baseline snapshot by name only.
- Permissions: a read-only identity must open images read-only (a writable
  open registers a header watch, which needs write permission). A refused
  write through a read-only handle (`EROFS`) is a client-side check; to prove
  the server-side permission, test operations the server must deny (image
  creation, a direct RADOS write, another namespace: `EPERM`/`EACCES`). Cephx
  changes apply to new connections only.
- Common pitfalls: one OSD with replica 1 passes `WaitForClean` but reports
  `POOL_NO_REDUNDANCY`; keep an `override.AddBlocklist` fence until the old
  lock owner has observed `ESHUTDOWN`.

### Preparing for client features

The client feature under test decides what the fixture must provide:

| Client feature | Server-side preparation |
| --- | --- |
| Clone, flatten | Format 2 images with `layering`; clone v1 needs a protected parent snapshot. |
| Trash move, restore, purge | An initialized pool; a dedicated namespace so purges do not touch other tests' trash. The Python binding converts trash deferment times with local time: run it with `TZ=UTC`. |
| Live migration | A replicated initialized pool, `layering` on source and target, source writers closed. |
| Group snapshots | Format 2 images; flush and close writers first. It is a checkpoint of those images, not an application transaction. |
| Exclusive lock | The `exclusive-lock` feature and two independent RADOS sessions; `rbd.ImageClients` shows the owner, `fault.Pause` and `override.AddBlocklist` freeze and fence it. |
| Encryption (LUKS1, LUKS2) | librbd with libcryptsetup (client role and `all` images); no `journaling` on the image. librbd has no rekey API: run `cryptsetup luksChangeKey` on the exported header. |
| Encrypted clone, flatten | A protected parent snapshot. A clone formatted with its own secret opens only with `encryption_load2` and every formatted ancestor's secret, so flatten it while the chain is loaded; a raw flatten leaves parent data the child secret cannot read. Pass the passphrases to Python `encryption_load2` as `bytes`. The binding converts each `str` into a temporary buffer and frees it before the load, so an earlier secret can be overwritten by a later one of the same length: the load then fails with EPERM on Squid, Tentacle and Umbrella, which is not missing clone or flatten support. |
| Erasure-coded data | An EC pool with `AllowOverwrites`, passed as the image's data pool. |
| Backup to another cluster | `rbd.ExportBackup` / `ExportIncremental` on one cluster, `RestoreBackup` / `RestoreIncremental` on the other. An encrypted image travels as its raw LUKS header and ciphertext: the restored image opens with its own secret, and a clone formatted with its own secret must be flattened first. A failed or canceled restore can leave a partly restored image; see [Failed restores](#failed-restores). |

### Failed restores

The restore functions never delete, roll back or repair the destination image,
because they cannot prove that it is theirs. When one returns an error, also
after its context ended, first stop a command that the error reports as a
`*ceph.NativeCommandUnstoppedError`. Then inspect the destination.

| Call | What can remain | What to do |
| --- | --- | --- |
| `RestoreBackup` | No image, an image with part of the data and snapshots, or the complete image. An import that fails by itself tries to remove its new image; one that is killed cannot. If the name was already taken, the import fails and the existing image is unchanged. | Remove the image if this restore created it and call again, or use a new name. |
| `RestoreIncremental` | The existing image with its old content, with the new size and part of the new data, or completely updated. The import creates the end snapshot of the diff after the data, so an end snapshot that this import created shows a complete update. One that the image already had shows nothing, also when the call failed before the import started. The baseline snapshot is unchanged. | List the snapshots before the call. If the end snapshot is new, the update is complete. If its origin is uncertain, verify the content. Otherwise roll the image back to the baseline snapshot (`rbd snap rollback`) and apply the diff again, or restore the full archive under a new name. |

A retry of `RestoreBackup` with the same name fails while the image exists.
After a stopped import, `rbd rm` can report that the image still has watchers
until Ceph expires the watch of the stopped client
(`osd_client_watch_timeout`, 30 seconds by default).

## Related guides

- [Native commands](native-commands.md) (including common
  `rbd` and `rbd mirror` commands),
  [Contexts and cleanup](contexts-and-cleanup.md),
  [Errors](errors.md).
