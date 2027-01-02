# CephFS subvolumes

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume` to give an
application that works in CephFS subvolumes the state its integration test
needs in an existing filesystem: subvolume groups and subvolumes with quotas,
data pools and RADOS namespaces, snapshots and clones, a Cephx principal
restricted to one subvolume, and directory pin policies. The filesystem, its
MDS topology and its data pools stay in the [cephfs package](cephfs.md); the
package starts no container. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a filesystem** with `cephfs.Run`, `cephfs.Start` or
   `cephfs.WithFilesystems`, and take its handle from
   `cephfs.Filesystems(cluster.Container)`.
2. **Create the resources** with `subvolume.CreateGroup(ctx, fs, cfg)` and
   `subvolume.Create(ctx, fs, cfg)`. Each returns an owned handle; operations
   on an existing resource are methods of its handle: `Resize`,
   `Subvolume.CreateSnapshot` and `Snapshot.Clone` (then `Clone.Wait`),
   `Subvolume.Authorize` (a principal for this subvolume), `OverridePin` on a
   subvolume or group, and `Subvolume.OverrideFileQuota` for a file count
   limit. Use `Clone.Cancel` to request cancellation of an unfinished clone.
3. **Hand it to the SUT**: pass `fs.FilesystemName` and `Subvolume.Path`, and
   run the client with `grant.Client.WithIdentity()` (the restricted
   principal) or `cluster.WithClient()` (admin keyring).
4. **Observe**: `subvolume.Info`, `subvolume.GroupInfo`,
   `subvolume.SnapshotInfo`, `subvolume.Names`, `subvolume.GroupNames` and
   `subvolume.AuthorizedClients` read native state by name, including
   resources the SUT created; `Subvolume.Snapshots`, `Clone.Status` and
   `PinPolicy` read an owned resource, and `Clone.Watch` reports the changes
   of an owned clone request.
5. **Clean up**: terminate the cluster; it removes the filesystem with every
   owned resource and principal. Use `Remove`, `Clone.RemovePartial`,
   `Authorization.Deauthorize`, `Authorization.EvictClients` and
   `PinOverrideHandle.Restore` or `FileQuotaOverrideHandle.Restore` only to test those steps or to restore state
   mid-test. To keep snapshots, use `Subvolume.RemoveRetainingSnapshots`.
   After `Clone.Cancel`, check the terminal status before removing a partial clone.

```go
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := cephfs.Run(ctx, image)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0] // tc-cephfs
volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "app", SizeBytes: 64 << 20, NamespaceIsolated: true})
if err != nil {
	t.Fatal(err)
}
grant, err := volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "app", Access: "rw"})
if err != nil {
	t.Fatal(err)
}
client, err := testcontainers.Run(ctx, appImage, grant.Client.WithIdentity())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
// The client mounts fs.FilesystemName with libcephfs and works under volume.Path.
```

To act on an asynchronous clone while it runs, `clone.Watch(ctx, cfg)` polls
its native status in one goroutine and sends changes on one channel, Progress
included, exactly as Ceph reports it. Receive the baseline before you cancel
the clone or inject the fault. A complete, failed or canceled status is the
last event, and `Stop` then returns nil: a failed clone is an outcome in that
event, not a watch error. A changed target incarnation, changed source names, fixture-tracked target
removal, filesystem identity loss and cluster termination end the watch.
Native target disappearance produces a read gap. Samples do not revalidate
the source snapshot incarnation under unchanged names. A completed target
remains observable after its source is removed. Stopping the watch never cancels the
clone, and `Clone.Wait` stays the readiness result. The lifecycle that every
Watch shares (baseline, gaps, overflow and `Stop`) is in
[watching state](contexts-and-cleanup.md#watching-state).

## Concepts and limits

- A handle is bound to the native resource it created: its filesystem, path
  and birth time. Editing its exported fields does not redirect an operation,
  copies share their state, and a replaced resource or a handle of another
  filesystem is refused. The name-based functions grant no ownership.
- Creation refuses an existing name instead of relying on Ceph's idempotent
  create, which could change an existing quota or layout. A non-nil handle
  returned with an error records an attempted creation; only a confirmed one
  can be changed.
- Quincy 17.2.0 to 17.2.3 have no named groups in this package.
  Their volumes module lacks `fs subvolumegroup info`, so `CreateGroup` returns `ceph.ErrUnsupported` before the native create.
  `GroupInfo`, `Create` in an existing named group without `DataPool`, and `DataPool.RemoveUnused` while a named group exists return the same error.
  The default group works on every release.
  A clone leaves an `_index` entry in the native group list there. It cannot be told from a group with that name, so `GroupNames` returns it and `RemoveUnused` refuses.
- The same patches report that a snapshot has pending clones without naming them.
  `SnapshotMetadata.HasPendingClones` is then true with an empty `PendingClones`.
  `Clone.Cancel` waits there until the snapshot has no pending clone at all, so cancel or finish the other clones of that snapshot too.
- Do not race the operations with raw `ceph fs subvolume` edits on the same
  resources; the CLI has no compare-and-swap. Admitted operations serialize across all
  filesystems of the cluster. A native wait such as quiesce `--await-for`
  holds the setup gate and can exhaust another caller's deadline.
- `Authorize` needs a namespace-isolated subvolume and creates a fresh
  principal; it never adopts an existing one. Deauthorize a grant before
  removing its subvolume. If you already removed the client, call
  `Deauthorize` to clear the remaining grant metadata. After `ReplaceKey`,
  the grant follows the replacement for cleanup. Use the returned client
  descriptor for subsequent client operations.
- Snapshots do not pause writers: use [`cephfs/quiesce`](cephfs-quiesce.md)
  or application synchronisation. Quota enforcement and usage accounting are
  native and can lag writes; removal moves data to Ceph's trash and purges
  asynchronously.
- The fixture reads the frozen path with `fs subvolume snapshot getpath`.
  Without it, the client image needs Python 3 and the CephFS module to
  mount a new session. An active `session.OverrideRefusal` prevents that
  mount. Creation checks access before writing. The reader requires exactly
  one canonical UUID directory under the snapshot, even after retention
  and recreation. Zero or multiple matches return `ceph.ErrNotImplemented`.
- Live grants, file quota overrides and pin overrides block removal.
  Deauthorize grants and restore overrides before removing the resource.
  A live override blocks removal with `ceph.ErrInvalidRequest`. If Restore
  finds an outside value on the same directory and inode, it preserves that
  value, releases the field and returns `ceph.ErrInvalidRequest`. The old
  handle keeps that error. Removal can proceed once the other overrides settle.
- Pins, file quotas, clones and the removal that retains snapshots run libcephfs
  in the client container; see
  [Operations that open a CephFS session](cephfs.md#operations-that-open-a-cephfs-session).
  A pin policy reports
  the local virtual xattrs, not inherited policy or actual MDS authority.

## Related guides

See also [Native commands](native-commands.md#cephfs-state-and-settings)
for what has no typed API,
[Contexts and cleanup](contexts-and-cleanup.md) and
[Errors](errors.md).
