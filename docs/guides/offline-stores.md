# Offline daemon stores

Recovery tests can detach an owned daemon, run native tools on its retained
store, then reopen it. The fixture retains ownership of the store throughout.
These operations build a recovery condition for a test; they do not implement
a repair procedure or choose which native mutations are correct.

## Retained OSD tools

Select `ceph.OSDStorage{}.WithVolume()` before starting the cluster. Detach
removes the OSD container and retains its store and MON registration. Open a
tool attachment with an explicit image containing the required native tools
and the Python supervisor. The tool container has no cluster network or
credentials supplied by the fixture. Its store path is inside that container,
not on the client machine or Docker host.

The updated project `essential` and `all` images include
`ceph-objectstore-tool` and `ceph-kvstore-tool`, as well as the supervisor
requirements. Select a tag compatible with the retained store; for a Ceph
20.2.4 cluster, for example:

```go
toolImage := "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-essential"
detached, err := osd.Detach(ctx)
if err != nil {
    return err
}
tool, err := detached.OpenOfflineTool(ctx, toolImage)
if err != nil {
    // A non-nil tool still owns partial setup; close it or terminate the cluster.
    return err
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
fixture-owned checkpoints are outside the attachment. Use native
`ceph-objectstore-tool` commands for PG export/import or object deletion;
their output and effects still need scenario-specific assertions after
Reopen. A successful tool command alone does not establish data recovery.

Container-local stores disappear with their containers, tmpfs depends on its
keeper, MemStore lives in the daemon process, and device-backed stores have
another owner's device lifetime. None is implied by the ordinary-volume
retained-store contract.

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
RocksDB store. Close the attachment before `detached.Reopen(ctx)`. Reopen
uses the existing store and address and waits for the MON to rejoin; it does
not bootstrap a new cluster or remove and re-add the member. Its return
confirms that the reopened MON is in quorum; other members may rejoin later.
If the next step requires every MON, wait for that full quorum explicitly.
Assert the cluster FSID, MON identity, quorum and recovered native state in
the test.

```go
toolImage := "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-essential"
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

The example uses the updated project `essential` image for a Ceph 20.2.4
store. A caller using the corresponding project `all` image may pass
`ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all` instead. Both
provide the OSD and MON tools; a compatible official image such as
`quay.io/ceph/ceph:v20.2.4`, or a custom toolkit, remains supported.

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
