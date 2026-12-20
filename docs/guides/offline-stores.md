# Offline daemon stores

Recovery tests can detach an owned daemon, run native tools on its retained
store, then reopen it. The fixture retains ownership of the store throughout.
These operations build a recovery condition for a test; they do not implement
a repair procedure or choose which native mutations are correct.

## Retained OSD tools

Select `ceph.OSDStorage{}.WithVolume()` before starting the cluster. Detach
removes the OSD container and retains its store and MON registration. Open a
tool attachment with an explicit image containing the required native tools
and the Python supervisor. The fixture supplies no cluster network, cluster
`ceph.conf` or admin credentials to the tool. The OSD's own keyring remains
in its store. The store path is inside the tool container.

Before detaching, check `docker version` and `printenv DOCKER_API_VERSION`
in the test environment. Mounting only the selected directory requires
Docker API **1.45 or newer** on both the engine and the effective client.
Even a newer engine can receive requests pinned to 1.43. Remove an obsolete
pin with `unset DOCKER_API_VERSION` and restart the test process to allow
negotiation. If the engine itself is too old, use a newer engine.

`OpenOfflineTool` checks the client API before creating the tool. An
incompatible version returns `ceph.ErrEnvironmentUnavailable` and leaves
the OSD detached. Detach and Reopen alone do not require subpath mounts.
After a failed open, close any non-nil tool with a fresh context. Only
after cleanup succeeds (or if no tool was returned) can you retry the open
or call `detached.Reopen` to bring the OSD back without a tool.

The official image includes `ceph-bluestore-tool`, `ceph-objectstore-tool`
and `ceph-kvstore-tool`, as well as the supervisor requirements. Select a tag
compatible with the retained store; for a Ceph 20.2.5 cluster, for example:

```go
toolImage := "quay.io/ceph/ceph:v20.2.5"
detached, err := osd.Detach(ctx)
if err != nil {
    return err
}
tool, err := detached.OpenOfflineTool(ctx, toolImage)
if err != nil {
    cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
    defer cancel()
    if tool != nil {
        if closeErr := tool.Close(cleanup); closeErr != nil {
            return errors.Join(err, closeErr) // retain ownership for cluster teardown
        }
    }
    _, reopenErr := detached.Reopen(cleanup)
    return errors.Join(err, reopenErr)
}
result, runErr := tool.Run(ctx, ceph.NativeCommand{
    Argv: []string{"ceph-bluestore-tool", "fsck", "--path", tool.StorePath()},
    Timeout: 2 * time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20,
})
closeErr := tool.Close(ctx)
if runErr != nil || closeErr != nil {
    return errors.Join(runErr, closeErr)
}
if !result.Complete() || result.ExitCode != 0 {
    return fmt.Errorf("offline fsck did not succeed: exit %d", result.ExitCode)
}
reopened, err := detached.Reopen(ctx)
```

Only the selected OSD directory is attached. Sibling OSD directories and
fixture-owned checkpoints are outside the attachment. To list placement
groups, pass the following command as separate arguments to `tool.Run`
while the attachment is open. Use `--no-mon-config` with
`ceph-objectstore-tool` to skip monitor configuration lookup in isolation.

```sh
ceph-objectstore-tool --data-path /store --no-mon-config --op list-pgs
```

[The OSD integration test](../../internal/integration/osd_offline_integration_test.go)
uses the same flag for PG export and import. It **deletes an object and
removes the PG** before importing the saved PG, compares the restored
payload and checks data after reopening. Use disposable test data.

Container-local stores disappear with their containers, tmpfs depends on its
keeper, MemStore lives in the daemon process, and device-backed stores have
another owner's device lifetime. None is implied by the ordinary-volume
retained-store contract.

### Transfer a PG between detached OSDs

Use two ordinary volume-backed BlueStore OSDs in the same disposable
cluster, a compatible toolkit and enough engine storage for the export.
Stop writes and identify the authoritative PG copy, its source OSD and
a destination that can accept the PG (including compatible maps and no
conflicting local copy). Detach both while MON quorum is available.

Open `source.OpenOfflineToolWithWorkspace(ctx, image, "pg-moves")`. Run
the first command through that attachment, verify the exit status and
file size, then close it successfully. Open
`destination.OpenOfflineToolWithWorkspace(ctx, image, "pg-moves")` and
run the second command there. Substitute the actual PG ID.

```sh
ceph-objectstore-tool --data-path /store --no-mon-config --pgid 4.0 --op export --file /work/pg
ceph-objectstore-tool --data-path /store --no-mon-config --op import --file /work/pg
```

Check the imported object bytes before closing the destination. The file
stays on the engine, so the 64 MiB native input and output limits still
apply only to command streams. Matching names share writable files across
attachments. Coordinate access and choose a fresh name per transfer.
Ordinary attachments, other names and other clusters do not mount these
files. Close removes the tool. Cluster Terminate removes the workspace
with the OSD volume. Close each tool before reopening its OSD.

A drill that exports, removes, imports and then marks an OSD lost needs
additional decisions. Verify a recoverable export before removing the PG
from the **source**. Only after verifying the import and confirming that
the original source is down, permanently abandoned and holds no other
needed data should that drill mark the **source OSD** lost. Both removal
and `osd lost` risk permanent data loss. Neither is part of the transfer.

### Extend a stopped OSD

Close any checkpoint. Open the detached OSD with `OpenOfflineTool`, then
call `tool.GrowBlock(ctx, 2<<30)` for an absolute target of 2 GiB on a
smaller block. This extends the existing sparse file without reserving
physical space. A smaller or equal target is rejected. The fixture checks
the original identity and records only a verified size change on the same
inode. External resizing and replacement still invalidate the store.

Run `ceph-bluestore-tool bluefs-bdev-expand --path /store` via `tool.Run`
and check its exit status. Close the tool, call `detached.Reopen(ctx)`,
then read back acknowledged data. Compare the same OSD's available
space (`AVAIL` or JSON `kb_avail` in `ceph osd df`) before and after
expansion with writes paused. The reported `SIZE` (`kb`) follows the
file length even when the allocator cannot use the added space.
Growth, expansion and startup are separate. A lost growth reply may leave
an unverified size, so do not assume a failure rolled back the file.
A startup attempt consumes the handle even if the daemon aborts.

## OSD checkpoint and restore

Create a checkpoint while the retained store is exclusively offline, before
opening a tool attachment. Supply a positive byte budget for the copy. The
checkpoint is private test state in the owned volume, including keys and
metadata; do not use it as a diagnostic archive or share it between clusters.
The volume helper needs Python 3 and GNU `cp` with `-a`, `--sparse=always`
and `--reflink=never`. Copy admission accepts regular files and directories;
symlinks, hard links and special files are refused.
The budget counts logical regular-file bytes plus 4096 bytes per entry and
for the root directory. Restoration can require two additional copies within
that budget: the checkpoint and its staging copy, alongside the original
store. Restore can be repeated until Close.

```go
checkpoint, err := detached.Checkpoint(ctx, maxCheckpointBytes)
if err != nil {
    return err // retain any returned checkpoint for cleanup
}
// Open an offline tool, perform the test's mutation and close the tool.
if err := checkpoint.Restore(ctx); err != nil {
    return err // retry Restore with a fresh context; do not reopen this store
}
if err := checkpoint.Close(ctx); err != nil {
    return err
}
reopened, err := detached.Reopen(ctx)
```

Close releases the checkpoint, not the restored OSD bytes. Reopen requires a
closed checkpoint and no open or unconfirmed tool attachment. An interrupted
restore does not authorize reopening partially restored bytes. The fixture
checks the retained OSD identity and native registration and records the new
block-file identity after legitimate restoration; it never initializes a
replacement store to make recovery succeed.

Sparse copying avoids allocating holes where the backing filesystem supports
them. Budget for checkpoint and restore staging space in addition to the
original store. Capacity failures remain failures, with owned partial copies
retained for cleanup. The operations are bounded by the caller's context and
their documented timeout.

A checkpoint restores one OSD's bytes. It does not restore MON maps, peer
OSDs, client state or the whole cluster. If the cluster progressed after the
checkpoint, reopening the restored replica exercises recovery from older
state; assert the intended outcome explicitly.

## Retained MON tools

Select `ceph.MonitorStorage{}.WithVolume()` before starting the cluster.
`MonitorContainer.Detach` takes the selected MON offline without removing its
monmap membership. It requires a surviving quorum, preserves the recorded
address and volume generation, and returns a `DetachedMonitor`.

Use `detached.OpenOfflineTool(ctx, toolImage)` and its `StorePath`, `Run` and
`Close` methods as above, with `ceph-kvstore-tool` arguments for the MON's
RocksDB store. The direct `ceph-kvstore-tool rocksdb` operations on the MON
store in [the MON integration test](../../internal/integration/mon_offline_integration_test.go)
run without `--no-mon-config`. They access the database directly.
Close the attachment before `detached.Reopen(ctx)`. Reopen
uses the existing store and address and waits for the MON to rejoin; it does
not bootstrap a new cluster or remove and re-add the member. Its return
confirms that the reopened MON is in quorum; other members may rejoin later.
If the next step requires every MON, wait for that full quorum explicitly.
Assert the cluster FSID, MON identity, quorum and recovered native state in
the test.

```go
toolImage := "quay.io/ceph/ceph:v20.2.5"
detached, err := monitor.Detach(ctx)
if err != nil {
    return err
}
tool, err := detached.OpenOfflineTool(ctx, toolImage)
if err != nil {
    return err // retain any non-nil tool for cleanup
}
result, runErr := tool.Run(ctx, ceph.NativeCommand{
    Argv: []string{"ceph-kvstore-tool", "rocksdb", tool.StorePath() + "/store.db",
        "get", "mon_config_key", "test-key"},
    Timeout: time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20,
})
if err := errors.Join(runErr, tool.Close(ctx)); err != nil {
    return err
}
if !result.Complete() || result.ExitCode != 0 {
    return fmt.Errorf("offline MON read did not succeed: exit %d", result.ExitCode)
}
reopened, err := detached.Reopen(ctx)
```

The example uses the official image for a Ceph 20.2.5 store. The smaller
`essential` and `all` role images of
[ceph-testcontainers-images](releases-and-images.md#choosing-an-image) of the
same release also provide the OSD and MON tools, and a custom toolkit remains
supported.

Older or custom role images may lack these utilities. Select an image that
actually supplies the requested tools and is compatible with the retained
store version. Missing capabilities fail explicitly; neither the fixture nor
the test harness silently substitutes an official image. Repository tests
reuse their selected essential/aggregate image unless
`CEPH_TEST_OFFLINE_TOOL_IMAGE` explicitly selects another toolkit.

## Ownership and failure

Only a current detached handle can open an attachment. A consumed handle,
foreign or changed registration, live daemon, competing attachment or
unconfirmed command refuses further conflicting access. Raw external Docker
or native commands are outside the fixture's serialization: do not attach
these volumes or restart removed daemon containers independently.

`Run` uses `ceph.NativeCommand` time, input and output limits. A nonzero native
exit is represented in the result; check it as well as the returned error.
Cancellation can leave command completion or container creation uncertain.
Keep every non-nil handle returned with an error. Retry `Close` with a fresh
context, or call cluster `Terminate`; an expired operation context is not a
cleanup context. A failed cleanup retains ownership and does not grant
permission to reopen or discard the store.

Cluster teardown settles offline attachments and copy operations before
releasing their stores. It removes only fixture-owned resources, including
partial setup and checkpoint data. Missing images, required tools and engine
mount capabilities are failures, not permission to inspect or adopt unrelated
host paths. Select an image with the native tool version appropriate to the
retained store; the fixture does not make arbitrary cross-release repair
commands compatible.
