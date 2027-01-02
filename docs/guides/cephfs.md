# CephFS filesystems

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs` to give an
application that uses CephFS (libcephfs, go-ceph, the Python binding) a
disposable cluster with the filesystem state its integration test needs:
filesystems, their MDS topology and data pools. The feature packages act on
those filesystems: subvolume groups and subvolumes, snapshots and clones,
principals restricted to one subvolume and directory pins in
[`cephfs/subvolume`](cephfs-subvolume.md), quiesce sets in
[`cephfs/quiesce`](cephfs-quiesce.md), client sessions and their limits in
[`cephfs/session`](cephfs-session.md), snapshot schedules in
[`cephfs/snapschedule`](cephfs-snapschedule.md). File I/O belongs to the client under
test; the package never mounts CephFS on the test host. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a cluster with filesystems**: `cephfs.Run(ctx, img,
   opts...)` creates the default filesystem `tc-cephfs` with one active MDS;
   `cephfs.WithFilesystems(cephfs.Config{...})` selects others (also on
   `ceph.Run`, `rbd.Run` and `rgw.Run`), and `cephfs.Start` adds one to a
   running cluster. `cephfs.Filesystems(cluster.Container)` returns their handles.
   On Ceph 17.2.0 to 17.2.8 and 18.2.0 to 18.2.2 a cluster can hold only one filesystem:
   selecting several, or adding one with `cephfs.Start` while another exists,
   returns `ceph.ErrUnsupported`, because the MONs of those releases cannot
   keep one filesystem's standby MDS from taking over a rank of another.
2. **Prepare the state** the scenario needs on a `*cephfs.Filesystem`:
   `ScaleMDS`, `AddMDS`, `AddDataPool`, `OverrideMaxFileSize`, `MDS.ForceReadOnly`;
   `snapschedule.Add`, `session.OverrideTimeouts`, `session.OverrideRefusal`,
   `session.OverrideRequiredFeatures`;
   in [`cephfs/subvolume`](cephfs-subvolume.md)
   `subvolume.CreateGroup` / `subvolume.Create` (quotas, data pools, RADOS
   namespaces), `Subvolume.CreateSnapshot` and `Snapshot.Clone`,
   `Subvolume.Authorize` (a principal for one subvolume) and
   `Subvolume.OverridePin`.
3. **Hand it to the SUT**: run the client in a container attached with
   `cluster.WithClient()` (admin keyring) or `grant.Client.WithIdentity()` (one
   principal), and pass it `fs.FilesystemName` and the subvolume path.
4. **Reproduce conditions and observe**: stop an MDS or `fault.Pause` a client,
   `quiesce.Start`, then check `MDSStatus`, `WatchMDSs`, `WaitReady`,
   `session.List`, `session.Watch`, `subvolume.Info`, `Clone.Status`,
   `Set.Watch`, `Lease.Watch`, `DataPools` and the `ceph` observation APIs.
5. **Clean up**: terminate the cluster; it removes owned filesystems,
   subvolumes, principals and daemons. Use the handles' `Remove`,
   `Deauthorize` and `Restore` only to test those steps or to restore state
   mid-test.

```go
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := cephfs.Run(ctx, image)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0] // tc-cephfs
volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "app", SizeBytes: 64 << 20})
if err != nil {
	t.Fatal(err)
}
client, err := testcontainers.Run(ctx, appImage, cluster.WithClient())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
// The client mounts fs.FilesystemName with libcephfs and works under volume.Path.
```

## Concepts and limits

- Everything in [`ceph`](cluster.md) applies to the cluster. Snapshot
  mirroring between two clusters is in [`cephfs/mirror`](cephfs-mirror.md).
- Images by role: the `Run` image runs the MON, MGR and control CLI and needs
  the MGR `volumes` and `mirroring` modules; the client image (the `Run` image
  only for an aggregate) needs the Python `cephfs` binding for the
  [operations that open a CephFS session](#operations-that-open-a-cephfs-session); MDSs use
  `ceph.ImageOptions.WithCephFSImage` or the `Run` image, and
  [one MDS can use another](releases-and-images.md#one-daemon-from-another-image); mirror daemons take
  their own image. The example's image contains every role.
  Keep every role on the same release.
  See
  [Releases and images](releases-and-images.md).
- Handles are owned by the cluster and bound to the native resource they
  created; a handle of another filesystem, or of a replaced resource, is
  refused. Fixture operations serialize within the caller's context; do not
  race them with raw `ceph fs` edits on the same resources.
- Clients: no kernel or FUSE mount. Clients are userspace libraries in Linux
  containers, or the test process with host networking on a Linux Docker host.
  A kernel mount is the opt-in [`cephfs/kernelmount`](cephfs-kernelmount.md).
  The fixture's own [libcephfs operations](#operations-that-open-a-cephfs-session) appear briefly in `session.List`.
- Encrypted (fscrypt) directories: the SUT sets the policy and holds the key;
  the fixture adds no encryption API. CephX key support depends on the client kernel.
  For kernels without `aes256k` support, select `ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})` when the image defaults to `aes256k`.
  `ceph-fuse` supports fscrypt only from
  21.2.0, where the MDS also requires MDS caps `allow *`.
- MDS: names, keys, entrypoint and networking are fixed; each MDS has a
  128 MiB cache. Damaged-metadata recovery, multi-rank replacement and
  `MDS.StartReplacement` with standbys are not provided.
- Snapshots do not pause writers: use `quiesce.Start` or application
  synchronisation. Quota enforcement and usage accounting are native and can
  lag writes; removal moves data to Ceph's trash and purges asynchronously.
- Native timing: a dead MDS is replaced only after `mds_beacon_grace` (15 s)
  unless failed with `ceph mds fail`; an unresponsive client is evicted after
  `session_timeout` (60 s) when another client wants its capabilities, otherwise
  after `session_autoclose` (300 s), and its address stays blocklisted for an
  hour. Against a silent MDS, libcephfs starts closing the session after `client_mount_timeout` (300 s by default).
  Allow up to 30 s more for session close, plus execution overhead.
  Shorten what a test waits for with `session.OverrideTimeouts` and client
  options.

## Operations that open a CephFS session

Some fixture operations read or change state that Ceph's commands do not
report. They run a short libcephfs program in the client container. The client
image then needs the Python `cephfs` binding, and the program opens a new client
session: it appears in `session.List`, and it fails while
`session.OverrideRefusal` refuses new sessions.

| Operation | What it reads or changes |
| --- | --- |
| `Filesystem.SubtreeAuthority` | The inode of the directory |
| `PinPolicy`, `OverridePin` and its `Restore` of a subvolume or group | The inode and the pin attributes |
| `Subvolume.OverrideFileQuota` and its `Restore` | The `max_files` quota |
| `Clone.Status`, `Clone.Wait` and the other operations of a clone | The UUID, inode and birth time of the clone |
| `Subvolume.RemoveRetainingSnapshots` | The snapshot IDs |
| `Subvolume.CreateSnapshot` and `SnapshotInfo`, on a release without `fs subvolume snapshot getpath`, such as Squid 19.2.0 to 19.2.3 | The path in the snapshot directory |
| `Lease.Snapshots` and `Lease.SnapshotListing` of `cephfs/snapschedule` | The names and inodes in `.snap` |

## Watching MDS ranks

To react to a filesystem's MDS topology while the SUT runs,
`fs.WatchMDSs(ctx, cfg)` polls the FSMap in one goroutine and sends a change
of the `FilesystemStatus` that `fs.MDSStatus` reads (max_mds, active ranks,
ordinary and replay standbys, each an `MDSDaemonStatus`) on one channel, with the FSMap and MDSMap epochs of that read. Receive the baseline
before you stop an MDS. A takeover, a restarted daemon's new GID and a
standby that registers again are events; a rank still in replay is in no
list, as in `fs.MDSStatus`. A filesystem recreated under the same name, a removed
filesystem and cluster termination end the watch. The watch never waits for
readiness; use `WaitReady` for the requested standby capacity. Its timeout error names the daemons that it last saw. A removed or recreated filesystem ends it at once with `ceph.ErrInvalidRequest`. The lifecycle
that every Watch shares (baseline, gaps, overflow and `Stop`) is in
[watching state](contexts-and-cleanup.md#watching-state).

To assert the rank holders and standbys of one `fs.MDSStatus` read or watch
event, such as a takeover by another GID, use the optional
[`cephfs/expect`](cephfs-expect.md) package.

## Observing deletion

Check namespace removal with the client first. Two observations help explain
why background work can continue after the old path disappears.

- `fs.PendingSubvolumeDeletions(ctx)` counts trash entries across the
  filesystem. The volumes module can omit the count before the first
  subvolume exists. Handle the error before comparing the result with zero.
  Quincy has the native command from 17.2.4 on; with an active MGR of an
  earlier patch the call returns `ceph.ErrUnsupported`.
- `fs.MDSPurgeQueue(ctx, rank)` samples one active MDS. Compare `Executed`
  across samples of the same filesystem, rank and daemon GID. A short burst
  can finish between reads of `Executing`. Start over after takeover or a
  counter reset. `ItemsInJournal` is an estimate that can overlap active work.

Neither observation attributes work to a particular path or establishes
when space becomes available.

### Hold a small deletion backlog

Use a dedicated cluster because the volumes purge queue serves multiple filesystems.
The `volumes` module declares `mgr/volumes/pause_purging` in Reef 18.2.8, Squid from 19.2.5, Tentacle and Umbrella.
Squid 19.2.4 and earlier do not have the option, so `override.SetConfig` returns an error there and no backlog can be held this way.
Start with a populated disposable subvolume, a known running purge worker and zero pending deletions on each participating filesystem.
Use `Observer.Configuration` to check for an existing `mgr/volumes/pause_purging` entry.
If another caller controls the option or the effective state is uncertain, stop before creating work that requires a resume.
A successful override of an already true entry gives you no ownership of the pause.

1. Record the available active manager's name and GID with `Observer.ManagerStatus`.
   Apply the [temporary setting](override.md) and register cleanup with the returned handle before checking the error.

   ```go
   hold, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{
   	Section: "mgr", Name: "mgr/volumes/pause_purging", Value: "true",
   })
   t.Cleanup(func() {
   	cleanup, cancel := context.WithTimeout(context.Background(), cleanupBudget)
   	defer cancel()
   	if err := hold.Restore(cleanup); err != nil {
   		t.Errorf("restore purge setting: %v", err)
   	}
   })
   if err != nil {
   	t.Fatal(err)
   }
   ```

2. After a successful apply, remove the subvolume and verify its name disappeared.
   Within a deadline, check that the expected trash count holds across several samples.
   To detect partial progress, also check that the recursive file count (`ceph.dir.rfiles`) on `/volumes/_deleting` stays stable.
   An existing job can keep deleting files while the entry count stays at one.
3. Check the active registration throughout the test.
   Abandon the hold on a change and proceed to cleanup.
   In [failover trials](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1363) on 19.2.7, 20.2.5 and 21.2.0, the new manager drained the queue even though the stored value remained true.
   Writing true again did not pause it.
4. Call `hold.Restore` with a fresh bounded cleanup context, even after cancellation or a partial apply.
   Retry a failed restore with the same handle and a live context.
   Check the original entry and wait separately for each filesystem's count to return to zero.
   Report unresolved restoration or drain failures.

## File size limit

`fs.OverrideMaxFileSize(ctx, bytes)` lowers the filesystem's `max_file_size`,
so that a client write ending past `bytes` or a truncate past it fails with
EFBIG while smaller files stay usable. `bytes` must be at least
`cephfs.MinMaxFileSize` (64 KiB), the native minimum. The limit is
filesystem-wide: it is not a quota, it does not count used capacity and it does
not shrink existing files. Clients check the limit from the MDSMap they hold,
so mount the client under test after the call returns.

The handle binds the filesystem's FSMap ID and the captured previous value.
`MaxFileSizeOverrideHandle.Restore` puts that value back; it refuses a value
that is neither the applied nor the captured one, and a filesystem recreated
under the same name. One override per filesystem may be active. Keep a non-nil
handle returned with an error, since a lost reply can leave the value changed.
`Restore` waits for the earlier write before reading the limit. If the
transport loses the terminal reply, the override stays active until disposal.

```go
limit, err := fs.OverrideMaxFileSize(ctx, cephfs.MinMaxFileSize)
if limit != nil {
	defer limit.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
// The SUT's write past 64 KiB now fails with EFBIG; a 4 KiB file still works.
```

## Read-only MDS

`daemon.ForceReadOnly(ctx)` sends `force_readonly` to the current process of
one owned MDS from `fs.MDSs()`, so the SUT meets a metadata server that still
answers but refuses metadata mutations with EROFS. The daemon must hold the
only active rank of its filesystem as up:active; its GID and rank come from the
FSMap and must match the process that answers `ceph tell mds.<gid> status`. A
standby, an edited or retired handle, a filesystem with more ranks and a daemon
that already reports `MDS_READ_ONLY` are `ceph.ErrInvalidRequest` before any
change; a daemon whose command list lacks `force_readonly` is
`ceph.ErrUnsupported`. The command goes to the GID, and the call returns once
the MON health reports that daemon read-only.

This is a one-way fault, not an override: Ceph has no command that makes the
process writable again, so `MDSReadOnlyFault` has no `Restore`. The fault ends
only when the process is replaced. Stop the daemon and fail its GID so that a
standby takes the rank, or restart it, and then call
`MDSReadOnlyFault.WaitReplaced`. It returns the new holder once the faulted
GID is gone from the FSMap, another owned GID holds the rank, that process
answers as the rank and its health does not report read-only. It never replaces
the process itself. Keep a fault returned with an error: the command may have
reached the daemon.

```go
// active is the *cephfs.MDS from fs.MDSs() whose DaemonName MDSStatus reports on rank 0.
fault, err := active.ForceReadOnly(ctx)
if err != nil {
	t.Fatal(err)
}
// A new client reads existing files; its writes fail with EROFS.
// Recovery: stop the daemon, run ceph mds fail <gid>, then
holder, err := fault.WaitReplaced(ctx)
// holder is the standby, under its own GID; mount a new client to write.
```

What it proves: the target process set its in-memory read-only state,
reports it to the MONs and refuses new metadata mutations, while a fresh client
still reads the data. What it does not prove: a metadata-pool failure (no OSD or
pool is touched), that a client which already held write capabilities or
buffered data lost them, how a single operation of a retained client ends,
anything about other ranks, or that a client which had a session with the
faulted process can write after the replacement. Mount a new client for each
phase.

## Checking directory authority

After changing a pin, call `fs.SubtreeAuthority(ctx, directory)` to see
the nearest boundary reported by the active ranks. Use the path and inode
from `PinPolicy` for the pin target. A subvolume's live path can be below
that target. Check that the observed inode still matches and that
`Boundary == Path` before claiming direct authority.

Each fragment names the reporting daemon, including its rank and GID.
Different fragments can belong to different ranks. When the boundary is
an ancestor, the observation does not resolve a child's hash to a fragment.
An error during migration leaves authority unknown. Take another sample
within the test deadline. Check the client's result separately because a
sample cannot identify which daemon served a request.
[`expect.SubtreeOwner`](cephfs-expect.md#subtree-owner) makes these checks on
one sample and explains each mismatch.

## Directory-pin timing

For a fixture that prepares several directory-pin handoffs on two or more
active MDS ranks, opt in with
`fs.OverrideTiming(ctx, cephfs.TimingProfile{DirectoryPins: true})`. The ordinary
fixture keeps Ceph's default timing. The profile accepts the
[measured MDS patches](daemon-timing.md#rechecking-a-profile) with an effective five-second
`mds_tick_interval`; it checks each target's native version and value before
changing anything. An unqualified release returns an error matching
`ceph.ErrNotImplemented`. Inspect `Target` and `Version` on the
`*ceph.OperationError` for the MDS and its observed release. It applies a
one-second interval to the current healthy owned active MDSs and verifies their
effective readback. Other filesystems and future scaled or replaced daemons are
outside its scope.

The returned values are existing `override.ConfigHandle`s. Schedule restoration
of **all** returned handles, in reverse order, even when application returns an
error. A partial application or uncertain write still needs restoration. The
zero profile changes nothing. Application serializes with filesystem topology
operations; external configuration writes and daemon restarts must not race it.

An already queued tick keeps its previous deadline. The first handoff can
therefore still wait five seconds, and application/readback costs can outweigh
the saving for a single pin. The tick also drives other MDS upkeep: this profile
is for directory-pin fixture setup, not session expiry, reconnection, failure
detection or fault-overlap timing. Restore before testing those behaviors and
wait for each daemon's effective configuration to return to its previous value.
Restoration preserves the original database entry or its absence; it does not
rewrite higher-precedence local or runtime settings.

See the compiled `ExampleFilesystem_OverrideTiming`. The opt-in native
`TestCephFSPinTimingQualification` compares baseline/profile runs in a balanced ABBA order
with the same image, topology, polling and file data. Each handoff verifies actual
MDS subtree authority, fresh libcephfs I/O and pin restoration; it reports both
handoff time and scenario time including timing application and restoration.
It is a [manual test](../contributing/testing.md#manual-tests); name it with `-run` on a Linux Docker host.

The consuming path is [MDS tick scheduling](https://github.com/ceph/ceph/blob/v20.2.4/src/mds/MDSDaemon.cc)
through [MDBalancer pin processing](https://github.com/ceph/ceph/blob/v20.2.4/src/mds/MDBalancer.cc),
which runs before the separate balancer interval check. Changing
`mds_bal_interval` does not select this wait. Numeric options can be updated at
runtime under [Ceph's option rules](https://github.com/ceph/ceph/blob/v20.2.4/src/common/options.h).

## Related guides

- [Native commands](native-commands.md#cephfs-state-and-settings)
  for what has no typed API; [Fault injection](fault-injection.md)
  (MDS failover, a read-only MDS, frozen and evicted clients, an MDS that
  ignores clients);
  [Contexts and cleanup](contexts-and-cleanup.md);
  [Errors](errors.md).
