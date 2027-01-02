# Running native commands

Anything the typed API does not cover can be done with Ceph's own tools,
which this module runs inside containers. The Go module never links librados
or uses cgo.

| You want to run | Use | Runs in |
| --- | --- | --- |
| The `ceph` CLI as `client.admin` | `cluster.Ceph(ctx, args...)` | The control container |
| `rados`, `rbd`, Python bindings | `Exec` on `cluster.ClientContainer(ctx)` | The client toolkit (client role) |
| `ceph-authtool` | `Exec` on `cluster.ControlContainer(ctx)` | The control container (essential image) |
| A command with bounded run time and output that must not outlive the call | `cluster.RunNativeCommand(ctx, target, command)` | The control container, a daemon container, or your attached container |
| A workload, a restricted identity or your own client software | A container attached with `WithClient` or `ClientConfig.WithIdentity` | Your container |
| A native client in the test process | `cluster.ConnectionConfig(ctx)` with host networking | Your process |
| `radosgw-admin` | `rgw.Gateway.Admin`, or `multisite.Fixture.ZoneAdmin` | The gateway or the zone's setup client |
| `rbd` on either side of a mirror link | `rbdmirror.Container.SourceRBD`, `DestinationRBD` | The link's setup clients |
| A daemon's admin socket command | `AdminSocket`, `ceph tell`, or `ceph --admin-daemon` | Control container or daemon container |
| A read-only snapshot for failure analysis | `diagnostics.Collect(ctx, cluster, config)` | Docker API and the control container |

`cluster.ControlContainer(ctx)` returns the container with the `ceph` CLI and the
admin keyring, and `cluster.ClientContainer(ctx)` starts the client toolkit on its
first call and returns it afterwards. This guide describes the details and traps
that matter when you run commands in them; see [`ceph`](cluster.md) for the cluster
itself.

## The ceph CLI

`Ceph` runs `ceph --connect-timeout 5 <args>` in the control container as
`client.admin` and returns standard output. Arguments are passed without a
shell; add `--format json` for anything you parse.

```go
out, err := cluster.Ceph(ctx, "osd", "pool", "ls", "detail", "--format", "json")
if err != nil {
	t.Fatal(err)
}
var pools []struct {
	PoolName string `json:"pool_name"`
	Size     int    `json:"size"`
}
err = json.Unmarshal(out, &pools)
```

- A non-zero exit returns the standard output with a `*ceph.NativeFailure`
  (exit code, errno, Ceph's reason with keys redacted). Standard output, which
  holds the keys of commands such as `auth get`, never appears in the error.
  See [Classified errors](errors.md#native-failures).
- `--connect-timeout 5` bounds only the connection to a MON. When it expires
  the CLI exits before sending the command, and `Ceph` connects again until a
  MON answers, `ctx` ends or a minute has passed. A stalled or electing MON
  therefore delays the command instead of failing it, and the command runs
  once.
- `Ceph` does not take the cluster's topology gate, so it can run while
  another goroutine adds or removes daemons. See
  [Contexts, ownership and cleanup](contexts-and-cleanup.md).

## Other CLIs

The client container has `rados`, `rbd` and the Python `rados`, `rbd` and
`cephfs` bindings, with `/etc/ceph/ceph.conf` and the admin keyring. The
control container (MON a until a second MON or a MON replacement starts a
separate one) runs the essential image and has `ceph` and `ceph-authtool`;
with split role images it has no `rados` or `rbd`, and with an aggregate image
it may, but do not rely on that. The examples below use this helper:

```go
// exec runs argv in ctr and returns standard output; standard error is in the error.
func exec(ctx context.Context, ctr testcontainers.Container, argv ...string) ([]byte, error) {
	code, reader, err := ctr.Exec(ctx, argv)
	if err != nil {
		return nil, err
	}
	var stdout, stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, reader); err != nil {
		return nil, err
	}
	if code != 0 {
		return stdout.Bytes(), fmt.Errorf("%s exited %d: %s", argv[0], code, stderr.String())
	}
	return stdout.Bytes(), nil
}

client, err := cluster.ClientContainer(ctx)
if err != nil {
	t.Fatal(err)
}
if _, err := exec(ctx, client, "rbd", "create", "--size", "64M", "rbd/disk"); err != nil {
	t.Fatal(err)
}
info, err := exec(ctx, client, "rbd", "info", "rbd/disk", "--format", "json")
```

`stdcopy` is `github.com/moby/moby/api/pkg/stdcopy`.

- The cluster owns the control and client containers. Do not stop, pause or
  reconfigure them, and do not edit files under `/etc/ceph` in them.
- In a single-MON cluster the control container is the MON. Run long or heavy
  workloads in your own client container so they do not compete with it.
- Cancelling `ctx` stops waiting for an `Exec` but does not stop the process
  in the container, and Docker buffers all of its output. Use
  [RunNativeCommand](#bounded-commands-with-confirmed-cleanup) when that
  matters, or native timeouts such as `--rados-osd-op-timeout 10` and
  `--rados-mon-op-timeout 10`.
- For pipes or redirections, run `sh -c` explicitly.

## Reading output

Decode only the fields you need and tolerate unknown ones: Ceph adds fields
between releases (see [Ceph releases and images](releases-and-images.md)).
These commands do not give usable JSON:

| Command | Output | Typed alternative |
| --- | --- | --- |
| `rados listwatchers` | Always text: `watcher=IP:port/nonce client.<id> cookie=<n>` | `Observer.ObjectWatchers` |
| `radosgw-admin bucket sync status` on Squid | Text; `--format json` is ignored | `multisite.SyncGroup.BucketSyncStatus`, `WaitBucketSyncReady` |
| `radosgw-admin sync status` | Combined metadata and data comparisons use the text output. A metadata-only wait can read the master metadata log directly. | `multisite.Fixture.SyncStatus`, `WaitSyncReady` |
| `rbd mirror pool info` on Squid | JSON without `mirror_uuid` and `remote_namespace` | `rbdmirror.Container.PolicyStatus` |

## Bounded commands with confirmed cleanup

`RunNativeCommand` runs one command under the supervisor the module uses for
its own native queries. Use it for oracle and probe commands whose run time
and output must be bounded and whose process must not outlive a canceled
call.

```go
result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
	Argv:      []string{"rados", "-p", "volumes", "stat", "greeting"},
	Timeout:   30 * time.Second,
	MaxStdout: 64 << 10,
	MaxStderr: 64 << 10,
	Label:     "stat greeting",
})
if errors.Is(err, ceph.ErrNativeCommandIncomplete) {
	t.Fatalf("incomplete: timed out %t, stdout truncated %t", result.TimedOut, result.StdoutTruncated)
}
if err != nil || result.ExitCode != 0 {
	t.Fatalf("rados stat: exit %d, %v", result.ExitCode, err)
}
```

`NativeCommandResult` has these fields:

| Field | Content |
| --- | --- |
| `Stdout`, `Stderr` | The output, up to `MaxStdout` and `MaxStderr` |
| `ExitCode` | The exit code of the command |
| `TimedOut` | The supervisor killed the command at its deadline |
| `StdoutTruncated`, `StderrTruncated` | The stream exceeded its limit, and the result has its first bytes |
| `InputWritten`, `InputDelivered`, `InputEOF` | How much of `NativeCommand.Input` was taken and passed on, and whether the input ended after all of it |

An error is about running the command, not about its exit:

- `ceph.ErrInvalidRequest`: the command is malformed, or the target is foreign,
  stopped or paused.
- `ceph.ErrImageCapability`: the target lacks `python3` or the program.
- `ceph.ErrEnvironmentUnavailable`: Docker failed, or the program could not be
  started for want of resources or because of a security policy.
- `ceph.ErrNativeCommandIncomplete`: the command timed out or its output was
  truncated. The result holds what there is.
- `*ceph.NativeCommandUnstoppedError`: the command may still run. Call its `Stop`.

[Native failures](errors.md#native-failures) has the full table.

- The target is the control container, a MON, MGR, OSD, RGW or MDS container
  of this cluster, or a container of yours on the cluster's network (the host
  network for a host-network cluster). Other containers are refused. The
  target must be running, not paused, and have `python3`, which runs the
  supervisor. Each call checks this on its target whatever the image: a
  stopped or paused target is `ceph.ErrInvalidRequest`, and one without
  `python3` is `ceph.ErrImageCapability`. The project's essential, client,
  cephfs, rbd-aux and rgw role images include `python3`; a custom image, or
  a role name alone, is not taken as proof of it.
- Output limits apply inside the container, before Docker buffers anything.
  A truncated object, map or JSON document is not evidence for an oracle:
  check `result.Complete()` or `ErrNativeCommandIncomplete`.
- A nonzero exit is not an error. Errors name the command by its label and
  never contain its arguments or output.
- Before logging output, mask keys and your own secrets with
  `diagnostics.Redact(ctx, cluster, result.Stderr, token)`. Assert on the raw bytes;
  redaction changes the data.

### Cancellation and cleanup

- At its deadline the supervisor kills the command's process group and, on
  Linux, reaps the descendants for up to 200 ms, so no zombie is left even
  where the first process does not reap orphans.
- A descendant that starts its own session (for example with `setsid`)
  leaves the group and is not stopped. So is a descendant that switches to
  another user in a container whose user lacks `CAP_KILL`. The cluster's
  containers and client containers run as root with Docker's default
  capabilities.
- When `ctx` ends first, the call stops the command inside the container
  before returning, within `ceph.NativeCommandStopTimeout` (15 seconds)
  independent of `ctx`. A start that Docker delivers after the stop runs
  nothing.
- If an attached command's output closes first, Docker exit inspection has
  a separate budget of up to 10 seconds before any stop attempt. Inspection
  can continue after the caller's context ends. A confirmed terminal exit
  can settle the command without a separate stop.
- When the stop cannot be confirmed (container paused or stopped, Docker not
  answering, supervisor killed, for example by the OOM killer), the error is a
  `*ceph.NativeCommandUnstoppedError` and the command may still run. Keep it
  and call `Stop` with a fresh context, for example after resuming the
  container:

```go
var unstopped *ceph.NativeCommandUnstoppedError
if errors.As(err, &unstopped) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := unstopped.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
}
```

- `Stop` also confirms a command of an earlier instance of a restarted
  container without signalling the new instance. A stopped container confirms
  nothing until it runs again, and after removal `Stop` returns nil.
- A container instance is identified by the start time of the first process
  in its PID namespace. A container that shares another PID namespace (for
  example `--pid=host`) keeps that identity across a restart, so a leftover
  command there is confirmed only after the container is removed.
- `Terminate` cancels running commands, waits for their calls, stops the ones
  they could not confirm and reports any it cannot stop. Afterwards
  `RunNativeCommand` fails.
- Stopping the process does not undo what it did. A MON command it already
  sent may have applied, and the call never runs a command again. Read back
  the outcome of a raw command yourself.

### Standard input

A worker that starts before its data exists can read the data from standard
input. Pass a `ceph.NewNativeInput()` with `MaxInput`, run the call in a
goroutine, and write once the worker is ready. The goroutine stores its
outcome and then closes `finished`; that channel is the only completion
signal, so the normal path and the cleanup can both wait for it without
competing for one value:

```go
input := ceph.NewNativeInput()
runCtx, cancel := context.WithCancel(ctx)
finished := make(chan struct{})
var result ceph.NativeCommandResult
var runErr error
go func() {
	defer close(finished)
	result, runErr = cluster.RunNativeCommand(runCtx, client, ceph.NativeCommand{
		Argv:      []string{"python3", "-c", worker},
		Timeout:   2 * time.Minute,
		MaxStdout: 4096,
		MaxStderr: 64 << 10,
		Label:     "comparison worker",
		Input:     input,
		MaxInput:  1 << 20,
	})
}()
// Registered after the cluster and client, so it runs before their removal,
// also when an assertion below ends the test early.
t.Cleanup(func() {
	cancel()
	_ = input.Close()
	<-finished
	var unstopped *ceph.NativeCommandUnstoppedError
	if errors.As(runErr, &unstopped) {
		ctx, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		if err := unstopped.Stop(ctx); err != nil {
			t.Error(err)
		}
	}
})
// Wait for the worker's ready receipt, then:
if err := input.Write(ctx, record); err != nil {
	t.Fatal(err)
}
_ = input.Close()
<-finished
if runErr != nil || result.ExitCode != 0 || !result.Complete() || !result.InputEOF ||
	result.InputDelivered != result.InputWritten || result.InputWritten != int64(len(record)) {
	t.Fatalf("worker exited %d after %d of %d input bytes: %v",
		result.ExitCode, result.InputDelivered, result.InputWritten, runErr)
}
// Then check the worker's own receipt of the record in result.Stdout.
```

The cleanup stops a command that the call could not confirm as in
[Cancellation and cleanup](#cancellation-and-cleanup), so an early failure
does not lose the `*ceph.NativeCommandUnstoppedError`.

- An input serves one command. `MaxInput` bounds all writes together; a write
  that would pass it is refused whole with `ceph.ErrInvalidRequest` and the
  input stays open. A slow reader does not hold up `Write`, because the
  supervisor buffers up to `MaxInput` bytes inside the container.
- `Write` returns once the stream to the container took the data. If its
  `ctx` ends after that, it returns the context error and the command may
  still get the data, so do not repeat such a write blindly.
- Once the command ended, closed its standard input, or was canceled or
  stopped, writes fail with `ceph.ErrNativeInputClosed`.
- `Complete()` does not check input. Equal `InputWritten` and
  `InputDelivered` with `InputEOF` show delivery into a pipe, not that the
  worker applied the records, so check the worker's own receipt as well.
- Input never appears in arguments, the environment, errors or diagnostics,
  but output is returned raw: a worker that handles secrets must not echo
  them.
- The target must be a container of the cluster's Docker engine, since the
  input uses the Docker attach API.

In short: start `RunNativeCommand` in a goroutine, write one record at a time to
the input, read the worker's receipt of each record through its own channel, such
as a file or an object, close the input, and then check `Complete()`, `InputEOF`
and the receipts.

### Oracle recipe: stat2, read and ceph-dencoder

Run oracle commands in a `WithClient` container so the test process needs
neither Ceph libraries nor cgo. Call `librados.so.2` through Python `ctypes`.
For the default admin identity, pass `None` to `rados_create`. For a client
configured with `ClientConfig.WithIdentity`, pass its `User()` instead.
Call `rados_shutdown` in `finally` because a client left to interpreter exit
can abort after its work is done.

Look up `rados_stat2` with `getattr(lib, "rados_stat2", None)`. When available,
it returns the object size and a `timespec` with seconds and nanoseconds.
Only if the symbol is absent, as on Quincy 17.2.8, use `rados_stat` with a
`time_t` output (`ctypes.c_long` on 64-bit Linux). Report the modification
time as `[seconds, 0]` in that case. The zero indicates second precision.
Treat a negative return from either call as an error.

Read the object with `rados_read` and print one JSON document with the stat
API name, size, modification time and base64-encoded bytes. Check the size
and decoded bytes against the original write and require a nonzero
modification time.

Fetch the current binary OSDMap with `ceph osd getmap` after creating the pool.
Choose a decoder in the same client container and check its release against the cluster before decoding.

- Prefer `ceph-dencoder` on `PATH` and check `ceph-dencoder version`.
- If the executable is absent but `/usr/bin/ceph-dencoder.gz` exists, decompress it into a private temporary directory, set mode `0700` and use its absolute path for both commands.
  Remove the directory afterwards.
- If both forms are absent, as in the Squid 19.2.0 pruned client, use the client role's `osdmaptool`.
  Check `osdmaptool --version` and run `osdmaptool --dump json /tmp/osdmap` for the decode step below.

Only absence permits switching tools.
Fail the check if the selected tool cannot run, reports a different release or fails to decode the map.
A successful object read alone leaves the binary map unverified.

The example assumes `ceph-dencoder` is on `PATH`.
Check the resulting JSON for the cluster FSID, a nonzero epoch and the newly created pool in `pools[].pool_name`.

```go
var decoded []byte
for _, step := range []ceph.NativeCommand{
	{Argv: []string{"ceph", "osd", "getmap", "-o", "/tmp/osdmap"}, Label: "get OSDMap"},
	{Argv: []string{"ceph-dencoder", "type", "OSDMap", "import", "/tmp/osdmap", "decode", "dump_json"}, Label: "decode OSDMap"},
} {
	step.Timeout, step.MaxStdout, step.MaxStderr = time.Minute, 4<<20, 64<<10
	result, err := cluster.RunNativeCommand(ctx, client, step)
	if err != nil || result.ExitCode != 0 {
		t.Fatalf("%s: exit %d, %v", step.Label, result.ExitCode, err)
	}
	decoded = result.Stdout
}
```

### Oracle recipe: self-managed snapshot write contexts

The Python binding produces self-managed snapshot write contexts:
`create_self_managed_snap`, `set_self_managed_snap_write([snap])` (it sorts the
IDs and uses the newest as sequence, so it cannot send a malformed context)
and `remove_self_managed_snap`. Run the writer and an independent reader as
two librados clients in one bounded command, on a pool created with
`CreatePool`.

The supported releases handle the contexts alike:

| Write context | Native result |
| --- | --- |
| Names an existing snapshot newer than the object's sequence | The OSD first preserves an existing object as a clone, which keeps the context's snapshots that are newer than the object's sequence and still exist |
| Sequence older than the object's | Accepted without a clone. With `LIBRADOS_OPERATION_ORDERSNAP` (512) it is refused with `EOLDSNAPC` (85) |
| Names a removed snapshot | Accepted; the clone keeps only existing snapshots. Removed snapshots alone make no clone |
| An ID the MONs never allocated | Accepted as clone ID and sequence. A snapshot allocated later with a lower ID is then not preserved on that object, and the MONs refuse to remove the ID (`ENOENT`), so the clone stays until the pool is removed |

Traps:

- `remove_self_managed_snap` returns before the OSDs trim the clone, and a
  read at the snapshot may still return its data. Poll `rados listsnaps` and
  a read with a deadline.
- Versions increase but are not consecutive; a write that makes a clone skips
  one. `get_last_version` reports the last request on that ioctx, not the
  object's version, and a read at a snapshot reports HEAD's version before
  the preserving write.
- Removing HEAD under a context leaves the snapshots readable.
- MemStore saves data only on a clean stop, so use the default BlueStore OSD
  to check durability across `OSDContainer.Stop` and `Start`.
- A timed-out or canceled command is killed before its `finally` runs.
  `Pool.Remove` deletes the owned pool with every clone.

### Oracle recipe: write outcomes

A writer cannot tell from its own result whether a write happened. Decide it
with a second client that reads the object back, and keep three cases apart:

- **Completion.** librados completes a write when the OSD committed it. On a
  file-backed BlueStore OSD, writes whose completion returned 0 survive a
  `SIGKILL` of the OSD. Message receipt is not the commit.
- **Local timeout.** `rados_osd_op_timeout` ends the call with `ETIMEDOUT`
  (`-110`) but does not cancel the write: an OSD still holding it runs it
  later. See [Delaying operations inside an OSD](fault-injection.md#delaying-operations-inside-an-osd).
- **Killed client.** An OSD discards a write it is about to start if it has
  already seen the client's connection close (`osd_discard_disconnected_ops`).
  Killing the client does not guarantee that order, so confirm from the OSD's
  operation record (no `started` event) and an independent read.

Do not retry an uncertain write or append blindly; if the first attempt ran,
the retry applies twice. Guard it with the version the independent client read
before the first attempt:

```python
with rados.WriteOpCtx() as op:
    op.assert_version(version)  # read before the first attempt
    op.append(b"record;")
    ioctx.operate_write_op(op, "log")
```

The guarded retry fails with `ERANGE` (34) when the object changed since that
read and with `EOVERFLOW` (75) when the version is newer than the object's.
Object versions come from the PG log, so versions of objects in one PG
interleave, and a refused write also consumes a version.

### Oracle recipe: erasure-coded pools

Which writes an erasure-coded pool accepts depends on
`ceph.ErasureCodeConfig.AllowOverwrites`. In the Python binding,
`ioctx.alignment()` returns the required alignment without overwrites and
`None` with them. On k=2, m=1 pools from `CreatePool`, the supported
releases return:

| Operation | Without overwrites | With overwrites |
| --- | --- | --- |
| `write_full` | Accepted, also of an unaligned size | Accepted |
| `append`, or `write` at the end | Accepted only while the end is a multiple of the alignment (8192); otherwise `EOPNOTSUPP` (95) | Accepted |
| `write` over existing bytes, `trunc`, `zero` | `EOPNOTSUPP` | Accepted |
| omap writes | `EOPNOTSUPP` | `EOPNOTSUPP` |
| xattrs | Accepted | Accepted |
| A write under a self-managed snapshot context | `write_full` preserves a clone first | A partial write preserves a clone first |

Assert the refusals instead of skipping them. A pool with `MinSize` equal to K
stays active (`active+undersized+degraded`, `2147483647` in the missing
`Acting` slot) and serves reads while one shard's OSD is stopped. Hold `noout`
with `override.SetOSDFlag` meanwhile.

## Changing configuration

| Need | Use |
| --- | --- |
| Inspect stored central configuration | `Observer.Configuration(ctx)` |
| Change a stored central entry for a test and restore it | `override.SetConfig` |
| Options that must exist at bootstrap | `ceph.WithConfigFile` |
| A daemon's effective value | `cluster.Ceph(ctx, "config", "show", "osd.0", name)` |

- `override.SetConfig` writes a central entry with a `Section` and optional
  `Mask` (such as `class:ssd`), including MGR module options such as
  `mgr/volumes/max_concurrent_clones`. For a write, success means Ceph
  acknowledged it and the exact entry was found at readback. Ceph does not
  include the normalized request in its acknowledgement. To verify a known
  native spelling, check the stored value with `Observer.Configuration`.
- A running MGR keeps a module option whose entry is removed with
  `config rm` until it restarts; only a set, including an empty value, reaches
  its modules. `Restore` of a `mgr/` option that was absent therefore stores
  an empty value before it removes the entry, so the running modules see the
  option unset again.
- Local files, command-line arguments and runtime overrides take precedence
  over the central database, and some options apply only after a restart.
  Check the effective value with `config show`.
- A local `WithConfigFile` value can remain effective after a successful
  central write. The setter refuses the bootstrap protocol switches under
  `MessengerV2Only` and `MessengerV2Secure`, and the six Messenger mode
  settings under `MessengerV2Secure`.
- `ceph tell <daemon> config set` changes one running daemon only, is lost on
  restart, and no handle restores it.

## Running your own client container

`WithClient` attaches your container to the cluster network with `ceph.conf`
and the admin keyring. `ClientConfig.WithIdentity` copies only a restricted
identity's keyring, at `client.KeyringPath()`. `cluster.CreateClient` creates that identity with the
capabilities you give it.

```go
reader, err := cluster.CreateClient(ctx, "reader", ceph.ClientCaps{
	Mon: "allow r",
	OSD: "allow r pool=volumes",
})
if err != nil {
	t.Fatal(err)
}
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
restricted, err := testcontainers.Run(ctx, facts.Images.Client,
	reader.WithIdentity(),
	ceph.WithIdleEntrypoint(),
)
testcontainers.CleanupContainer(t, restricted)
if err != nil {
	t.Fatal(err)
}
_, err = exec(ctx, restricted, "rados", "--id", reader.User(), "-p", "volumes", "ls")
```

- The client must select its identity: `reader.User()` (`reader`) for
  `--id`, librados and go-ceph; `reader.Name()` is `client.reader`.
- Established sessions may keep their tickets after
  `ClientConfig.UpdateCaps` or `ClientConfig.Remove`, so check permission changes with a
  fresh connection.
- With split role images the essential image is not a client image; use `facts.Images.Client` from the checked lookup above
  or an image with your own client libraries. Neither option installs software.
- You own these containers: terminate them before the cluster. After a MON
  replacement, `cluster.RefreshClientMonitorConfig(ctx, client)` updates their
  `mon_host`.

For a native client in the test process, `cluster.ConnectionConfig(ctx)`
returns `ceph.conf` and the admin keyring. Daemons must be reachable from the
process, which normally requires `ceph.WithHostNetwork()`; see
[Host network and native clients](host-network.md).

## Daemon counters

Use a counter when the client result alone leaves a question about where
work happened. Take one sample before the operation and one after it.
Check the client result independently. Background work and other clients
can contribute to a daemon-wide increase.

On Reef and later the native commands
are `counter schema` and `counter dump`. They include labeled instances
that `perf dump` omits. The methods select one group locally and match
schema and dump by the entire label set. A group can appear only after
the corresponding service, peer or image starts.

On Quincy the MDS lacks `counter schema`.
`MDSCounters` reads `mds_server` as one unlabeled row from `perf schema` and `perf dump` on the active GID.
It returns `ceph.ErrNotImplemented` for other groups on daemons without the command.
A missing `mds_server` group in both perf responses still returns `ceph.ErrCounterMissing`.

On Quincy, RBD mirror `ImageCounters` matches the exact destination
`pool/[namespace/]image` in both `perf schema` and `perf dump`. For
`rbd_mirror_image_` it reads replay as entries, and for
`rbd_mirror_snapshot_image_` it reads snapshots_time and replay_bytes as
sync time and bytes. It rejects pointer-suffixed duplicates even if the
exact name is present. Only this image-specific read derives labels.
Generic per-image groups still return `ceph.ErrNotImplemented`.

On Quincy, `cephfs-mirror` keeps no mirror counters, in `perf dump` either.
`PeerCounters` and the `cephfs_mirror*` groups return `ceph.ErrUnsupported`.
`DirectoryStatus` still reports the snapshots synced for one directory.

| Handle | Access path | Example group and interpretation |
| --- | --- | --- |
| `MonitorContainer`, `ManagerContainer`, `OSDContainer` | `Counters` via the shared admin socket | `cct.total_workers` is a worker count gauge |
| `Filesystem` | `MDSCounters` via tell to the active GID | `mds_server.req_readdir_latency` counts directory reads and sums seconds |
| `Gateway` | `Counters` via the gateway's private socket | `rgw.req` counts requests at that gateway |
| CephFS mirror `Daemon` | `Counters` via the daemon socket | `cephfs_mirror_peers` has one row per peer binding. `PeerCounters` checks the session and UUID |
| RBD mirror `Daemon` | `Counters` via the receiver socket | `rbd_mirror_journal_image` or `rbd_mirror_snapshot_image` belongs to an assigned replayer. `ImageCounters` checks that assignment |

For example, after checking the error from `fs.MDSCounters(ctx, 0, "mds_server")`
and verifying a single unlabeled row, read
`sample.Rows[0].Values["req_readdir_latency"].Average`. Check that the
average exists. Its `Count` is the native `avgcount` and `Sum` retains the
native decimal number. An observed zero count has no meaningful mean.
Read the field's `Schema` for native type, units and description. A nil
metadata pointer means unreported. Native units of "none" can still
describe a time in seconds or a number of events.

A missing map key is an absent field. Use `errors.Is` with `ceph.ErrCounterMissing`
for an absent group, `ceph.ErrCounterMalformed` for invalid data and
`ceph.ErrSampleChanged` for a detected change during sampling.
A daemon that restarts or stops during the read is such a change.
A daemon that is not running when the read starts is refused with `ceph.ErrInvalidRequest` and does not match `ceph.ErrSampleChanged`.
`OSDContainer.EffectiveConfig` and `rgw.Gateway.EffectiveConfig` report both cases
with the same errors. Command failures
propagate as errors. Reads have a 30-second collection budget and respect
shorter caller deadlines. Each command samples independently.

Compare the daemon, `ContainerID`, `StartedAt`, group and labels. For MDS,
also compare filesystem ID, rank and GID. Start over after a replacement,
reassignment, reset or decrease in a cumulative value. Native counters
can reset while the process survives. A reset followed by enough work,
or a change and return between reads, can go undetected.

### OSD histograms

`osd.Histograms(ctx, "osd")` pairs
`perf histogram schema` with `perf histogram dump`. Each field's
`Histogram.Values[i][j]` counts observations in bucket i of `Axes[0]` and
bucket j of `Axes[1]`. Keep axis order, minimum, quantum, scale and bucket
count together. Check the axis names for units. The counts are cumulative
and do not give exact percentiles. A group without distributions returns
`ceph.ErrCounterUnsupported`. Ordinary MON and MGR worker gauges do not provide
these distributions.

## Daemon admin sockets

Use `AdminSocket` on an owned `MonitorContainer`, `ManagerContainer`,
`OSDContainer` or `cephfs.MDS` to reach its local socket without the
Messenger or Cephx:

```go
status, err := osd.AdminSocket(ctx, "status") // osd is the *ceph.OSDContainer of osd.0
```

MON, MGR and OSD commands run in the control container over a shared run
directory. An MDS command runs in the MDS container, whose image must
include `ceph` and `python3`. The `cephfs` role image includes both.
A paused MON, MGR or OSD can leave the CLI waiting until its deadline.
A paused or stopped MDS is refused before dispatch. If it pauses or stops
during a command, cleanup may need the container to resume or be removed.

The cluster registers each command before releasing the topology lock.
A command whose termination cannot be confirmed remains registered against
the daemon instance. Its error contains `*ceph.NativeCommandUnstoppedError`;
call `Stop` with a fresh context to retry cleanup. MON replacement, daemon
removal (including MDS removal) and cluster termination also settle
registered commands. Removal fences the instance against new commands,
including `RunNativeCommand`, even if a later removal step fails.

`ceph tell` from the control container works for MON, MGR, OSD and MDS
daemons, but travels over the Messenger like any client request:

```go
sessions, err := cluster.Ceph(ctx, "tell", "mds."+fs.FilesystemName+":0",
	"session", "ls", "--format", "json")
```

`ceph --admin-daemon <socket>` runs the `ceph` CLI in the container you exec
it in, which must also see the daemon's socket. In a daemon's own container
that is the daemon's image. The project's role images include the CLI:
essential for MON, MGR and OSD, cephfs for MDS and `cephfs-mirror`, rbd-aux
for `rbd-mirror`, and rgw for gateways (see
[Role images](releases-and-images.md#role-images)). A custom daemon image may
lack it. Only the MON, MGR and OSD `AdminSocket` methods are independent of
the daemon image.

| Daemon | Socket inside its container | Handle |
| --- | --- | --- |
| MON | `/var/run/ceph/ceph-mon.<name>.asok` | `cluster.Monitors(ctx)[i]`, `DaemonName` |
| MGR | `/var/run/ceph/ceph-mgr.<name>.asok` | `cluster.Managers(ctx)[i]`, `DaemonName` |
| OSD | `/var/run/ceph/ceph-osd.<id>.asok` | `cluster.OSDs(ctx)[i]`, `ID` |
| MDS | `/var/run/ceph/ceph-mds.<id>.asok` | `fs.MDSs()[i]`, `DaemonName` |
| `rbd-mirror` | `/tmp/rbd-mirror.asok` | `rbdMirror.Daemons()[i]` |
| `cephfs-mirror` | `/var/run/ceph/cephfs-mirror.asok` | `cephfsMirror.Daemons()[i]` |

The mirror daemon images contain the `ceph` CLI:

```go
out, err := exec(ctx, rbdMirror.Daemons()[0], "ceph", "--admin-daemon",
	"/tmp/rbd-mirror.asok", "rbd", "mirror", "status")
// The argument is <filesystem>@<fscid>; fscid is the "id" of "ceph fs get <filesystem>".
out, err = exec(ctx, cephfsMirror.Daemons()[0], "ceph", "--admin-daemon",
	"/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "status", "tc-cephfs@1")
```

Prefer the typed observers when they cover your case:
`rbdmirror.Daemon.Status`, `rbdmirror.Container.ReceiverStatus`, `ImageStatus`,
`cephfsmirror.Container.DirectoryStatus`.

### Observing Cephx keys from the daemon side

No admin socket command prints a daemon's own key or its rotating service
secrets.

- **The daemon's key.** After `RotateKey` of
  `OSDContainer` or `ManagerContainer`, `auth get-key` on the MONs returns the
  new key, and a restart of the daemon proves it authenticates with its
  keyring files.
- **Service secrets.** The MONs rotate each service's secret every
  `auth_service_ticket_ttl`. Raise the daemon's `debug_auth` and read its
  container logs: it logs the secrets it holds at every MON client tick, and
  the secret ID that decrypted each client ticket it accepts.

```go
_, err := osd.AdminSocket(ctx, "config", "set", "debug_auth", "10/10")
// ... let a client connect to osd.0 ...
logs, err := osd.Logs(ctx)
```

| Event | Squid from 19.2.6, Tentacle from 20.2.4, Umbrella | Earlier Squid and Tentacle patches |
| --- | --- | --- |
| Secrets held, one line each | `RKR(...).dump_rotating  id 3 <secret> expires <time>` | `auth:  id 3 <secret> expires <time>` after `auth: dump_rotating:` |
| A client ticket accepted | `cephx: cephx_verify_authorizer: decoded service osd secret_id=3`, then `global_id=<client>` | `cephx: verify_authorizer decrypted service osd secret_id=3` |

- A daemon holds three secrets: previous, current and next. With a short
  `AuthConfig.ServiceTicketTTL` (for example 10 seconds) and a
  `mon_tick_interval` of 1 second through `WithConfigFile`, the highest ID
  grows by one per lifetime.
- The log contains the secrets. Use it only on disposable clusters and set
  `debug_auth` back to `1/5` afterwards.
- On Tentacle 20.2.4, a MON at `debug_auth` 10 also logs the session key and
  service secret of every ticket it builds; later patches were not checked. Do not raise a MON's `debug_auth`
  in a run whose logs you keep or upload.
- On Squid from 19.2.6, Tentacle from 20.2.4 and Umbrella, `ceph auth dump-keys --format json`
  lists the same secret IDs and expirations under `rotating_secrets`. Earlier
  patches have no such command.

To keep the first rejected authentication without any key, see the
[first-failure recipe](messenger-client-fixtures.md#recipes-outside-this-module).

## RBD mirror setup clients

`SourceRBD` and `DestinationRBD` run `rbd <args>`, without a shell, in the
link's setup client for that side. Use them for operations the link does not
wrap, such as promotion, demotion or resync:

```go
_, err := mirror.DestinationRBD(ctx, "mirror", "image", "promote", "images/disk")
```

They run under the supervisor that `RunNativeCommand` uses. The supervisor
stops a command shortly before `ctx`'s deadline and keeps at most 16 MiB of
its standard output; a command that it stopped or that wrote more returns an
error that wraps `ceph.ErrNativeCommandIncomplete`. A call whose `ctx` ends
stops the command before it returns, and a stop that cannot be confirmed
returns a `*ceph.NativeCommandUnstoppedError`, as described in
[Cancellation and cleanup](#cancellation-and-cleanup). The link's own setup
commands run the same way, so a canceled setup leaves no command running for
the next operation to race.

Writer fencing, waiting for replication and split-brain resolution stay your
test's decisions. Changing the link's mode, scope, namespace mapping or peer
through these clients makes later typed operations refuse to run, because
they check the policies captured at setup.

Commands that RBD and RBD mirroring tests commonly need:

```sh
# images, snapshots, locks and watchers (in a client container)
rbd create --size 64M --image-feature layering,exclusive-lock volumes/disk
rbd snap create volumes/disk@before
rbd status volumes/disk --format json          # watchers
rbd lock ls volumes/disk --format json        # locker identities and IDs
rbd info volumes/disk --format json           # format and image ID
rados -p volumes lock info "rbd_header.${image_id}" rbd_lock --format json  # includes type and tag
rbd namespace list --pool volumes --format json
rbd trash list --pool volumes --namespace tenant-a --format json

# mirroring (through SourceRBD/DestinationRBD, without the leading "rbd")
rbd mirror pool info volumes --format json
rbd mirror pool status volumes --verbose --format json
rbd mirror image status volumes/disk --format json
rbd mirror image snapshot volumes/disk
rbd mirror image demote volumes/disk
rbd mirror image promote volumes/disk            # add --force only to simulate split-brain
rbd mirror image resync volumes/disk
rbd mirror pool peer remove volumes <peer-uuid>
rbd mirror snapshot schedule add --pool volumes 1m

# inside an rbdmirror.Daemon container
ceph --admin-daemon /tmp/rbd-mirror.asok rbd mirror status
```

`rbd-mirror` reads its options from the destination cluster's central
configuration (`client` section) when it starts; set them with
`override.SetConfig` on the destination before `AddDaemon`. Its logs go to
standard error (`daemon.Logs(ctx)`).

## CephFS state and settings

Anything without a typed CephFS API is a `cluster.Ceph` call (no shell; add
`--format json` for machine-readable output):

```go
out, err := cluster.Ceph(ctx, "fs", "status", fs.FilesystemName, "--format", "json")
out, err = cluster.Ceph(ctx, "fs", "dump", "--format", "json")
_, err = cluster.Ceph(ctx, "fs", "set", fs.FilesystemName, "max_file_size", "1073741824")
out, err = cluster.Ceph(ctx, "fs", "subvolume", "ls", fs.FilesystemName, "--group_name", "tenants")
out, err = cluster.Ceph(ctx, "tell", "mds."+fs.FilesystemName+":0", "session", "ls", "--format", "json")
out, err = cluster.Ceph(ctx, "tell", "mds."+fs.FilesystemName+":0", "dump_ops_in_flight")
_, err = cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(gid, 10)) // GID from MDSStatus
```

- Use `mds.AdminSocket(ctx, "session", "ls")` for local sessions. The MDS runs
  with `--mds-cache-memory-limit 134217728` (128 MiB) on its command line, so
  central configuration cannot change that option.
- CephFS mirror policy and assignment are `fs snapshot mirror ls`, `dirmap`,
  `peer_list`, `daemon status` and `show distribution` on the source; each
  mirror daemon's admin socket (`/var/run/ceph/cephfs-mirror.asok`) takes
  `fs mirror status <fs>@<fscid>` and `fs mirror peer status <fs>@<fscid> <peer>`.
  Reef 18.2.4 and Squid 19.2.0 report cumulative peer bytes but omit `last_synced_snap.sync_bytes`.
  Reef 18.2.5 and Squid 19.2.1 add that per-snapshot count.
  Squid and Tentacle print the peer status as `{directory: entry}`; Umbrella
  21.2.0 nests the same entry as `{"metrics": {directory: {"peer": {peer:
  entry}}}}` and prints `sync_bytes`, `sync_duration` and `sync_time_stamp`
  as rounded text. `DirectoryStatus`, `WatchDirectory` and a directory
  removal's release observation read both shapes.
- For an owned subvolume, use [`Subvolume.RemoveRetainingSnapshots`](cephfs-subvolume.md#order-of-use).
  Avoid `fs subvolume rm --retain-snapshots` on a full cluster or data pool on Squid 19.2.6 and Tentacle 20.2.0.
  A failed removal can leave the subvolume unreadable even after space returns.
  Restore capacity before retrying the typed call.
  It checks for retained state first and can resend the removal only if the original live subvolume and captured snapshots still match.
  An unreadable source needs native inspection or cluster cleanup.
- Recreating a retained name with the CLI creates a new subvolume with a new UUID.
  Retry that creation on `EAGAIN` while Ceph is still purging.
  Typed handles do not adopt the recreated subvolume.
- Custom metadata requires native commands.
  A `snapshot-retained` subvolume has no live path and refuses custom metadata calls.
  Snapshots and clones do not copy a subvolume's custom metadata, and Ceph lower-cases metadata keys.

Raw commands on resources that typed handles own are outside the handles'
contract: fence other writers and do not run fixture operations on the same
resources at the same time.

## RGW administration

`rgw.Gateway.Admin` runs `radosgw-admin --format json` inside a running
gateway, with its realm, zonegroup, zone and keyring:

```go
gateways, err := rgw.Gateways(ctx, cluster)
if err != nil {
	t.Fatal(err)
}
stats, err := gateways[0].Admin(ctx, "bucket", "stats", "--bucket", "photos")
```

- Flags that change the scope or connection (`--rgw-realm`, `--rgw-zone`,
  `--conf`, `--keyring`, `--id`, `-c`, `-m`, ...) and arguments with control
  characters are refused.
- Successful output may contain credentials. A failure's output is redacted
  from the error, which carries a `*ceph.NativeFailure` without a reason.
- Do not modify users that the fixture created with `CreateUser` while it
  uses them. A role created with `CreateRole` may be edited natively, for
  example to revoke a permission, but `Role.Remove` refuses it until the
  role is back as the fixture created it.
- Gateway-local administration requires `python3` with Linux process group
  support in the gateway image. Missing support is reported as
  `ceph.ErrImageCapability` when the command is requested.
- The call is bounded by `ctx` alone, not by the cluster's startup timeout.
  Give a slow maintenance command, such as `user stats --sync-stats` or
  `reshard process`, a deadline that fits it. The gateway's supervisor stops
  `radosgw-admin` 15 seconds before the deadline, or at half the remaining time
  of a short one, and Admin reports that it was stopped. A `ctx` that ends first
  stops the command too: Admin takes up to about 10 seconds of its own for that
  and then returns the error of `ctx`. The command is never repeated, and the
  outcome of a stopped change is unknown.
- A command that hangs uses its whole deadline, so give each command a
  context with its own bound instead of the test's. At its own limit the
  supervisor stops the command with SIGABRT, and with SIGKILL 2 seconds later,
  and the error then says where it waited: `radosgw-admin
  still ran after 105s and was stopped; when it was stopped, thread
  radosgw-admin was in ...`, followed by the first frames of that thread
  (function names of the binary, without arguments or addresses).
- The same error says what that thread had asked of RADOS and did not get,
  from the events of the command's RADOS client that Ceph dumps on the
  signal. `through client.4440 the signalled thread submitted 12 requests in
  them, 1 without a reply: tid 12 [call rgw.bucket_list] of .dir.<id>.3 in
  @6 to pg 6.2 on osd.0 at 04:33:24.801` names each request that has no
  reply (`to no OSD` is one without a target in the command's OSD map; after a
  resend the placement group and OSD are those of the latest send);
  `0 without a reply` means that the thread waits for something else. Then
  come the thread's last events, which give the OSD map epoch each request
  was computed for, and what the other threads logged for these requests
  (the reply with its result, a laggy mark) and the OSD maps received
  since. The latest events alone would be the five-second watch pings. All
  parts are bounded. The name of an object in an access key or Swift key
  namespace is the key's identifier, and many events name an object without
  its namespace. So an event's text is shown only when it cannot name a key
  object: a kind of event without an object name, one that has the locator
  next to the name, or a reply to a request whose submission is among the
  events. Any other event reads `an event whose text may name an object`,
  `an event of a key object` or `an event of request N, which was submitted
  before these events`. To have this, every `radosgw-admin` of the gateway
  runs with `--debug-objecter=0/20` and `--log-max-recent=10000`: the events
  stay in the command's memory, and a command that ends normally writes none
  of them. An argument of yours for one of these options comes later and
  wins.
- When `radosgw-admin` crashes, the error names the signal, its thread and the
  first frames, and ends with the last events of the RADOS client as above. It
  says how many bytes of standard output the command wrote and whether they are
  one complete JSON document, never what they say.

Commands that RGW tests commonly need:

```go
stats, err := gateway.Admin(ctx, "bucket", "stats", "--bucket", "reports")
_, err = gateway.Admin(ctx, "lc", "process", "--bucket", "logs")
_, err = gateway.Admin(ctx, "reshard", "add", "--bucket", "big", "--num-shards", "17")
_, err = gateway.Admin(ctx, "caps", "add", "--uid", user.ID(), "--caps", "usage=write")
_, err = gateway.Admin(ctx, "role-policy", "put", "--role-name", role.Name(), "--policy-name", "deny", "--policy-doc", deny)
```

- For a temporary limit on one bucket, use `User.BucketStats` and
  `User.OverrideBucketQuota`. A successful raw quota command alone does not
  establish that the bucket exists.
- To see a failure's native text, run the same `radosgw-admin` command with
  `gateway.Exec`; the container has the cluster configuration and admin keyring
  at the default paths. Do not rely on RGW tools in the control container: it
  runs the essential image, which has no `radosgw-admin` when the cluster uses
  split role images (`ImageSet`). The default aggregate image happens to have
  it, but that is not part of the fixture's contract.
- For the persistent queue of a bucket notification topic, prefer
  `notification.Queue` of [`rgw/notification`](rgw-notification.md)
  to `topic stats` and `topic dump` through Admin: it checks the topic's tenant,
  name and ARN, bounds the sample and leaves out push endpoints and their
  arguments, which can carry credentials.
  For [topics owned by an account](rgw-notification.md#topics-owned-by-an-account), use `Gateway.Admin` with `--account-id` because `notification.Queue` cannot read them.
- Admin Ops REST requests are SigV4-signed HTTP requests to the gateway
  endpoint, signed with a dedicated user created with `UserConfig.AdminCaps`
  (such as `"users=read;usage=read;buckets=read"`). The fixture never grants the
  global `admin` flag.
- Server-side RGW options go to `override.SetConfig` with section
  `client.admin` before `rgw.Start`, or to `[client]`/`[client.admin]` of a
  `ceph.WithConfigFile` file; many take effect only when the gateway starts, so
  restart it and resolve `S3Endpoint` again.
- The Beast frontend, a thread pool of 4 and an 8-second exit timeout are on the
  daemon command line and cannot be changed through configuration.
  A gateway releases its watches during that time, so stop it with a longer
  grace; the fixture's own restart uses 10 seconds.
  Multisite gateways also have a sync lease, 30 seconds by default; see
  [Sync lease period](rgw-multisite.md#sync-lease-period).
- On Ceph 19 (Squid), `role get` for a missing role exits with status 2 like on
  Tentacle but also prints one ENOENT log line.

In multisite fixtures, `ZoneAdmin(ctx, name, ...)` addresses any owned zone by
name, including those of a `multisite.WithTopologyConfig` fixture. It passes the
zone's scope but does not add `--format json`. Like `Gateway.Admin`, it
refuses flags that change the scope or connection, redacts a failure's
output and runs `radosgw-admin` supervised, in the zone's setup client: a
call whose `ctx` ends stops the command before it returns, or returns a
`*ceph.NativeCommandUnstoppedError`. Do not edit periods or zones while `AddZone`,
`AddZonegroup`, `RemoveZone`, `SyncGroup.Apply` or a metadata master transition
runs.

## Diagnostics

`diagnostics.Collect` gathers a
bounded, read-only, JSON-serializable snapshot with a fixed set of Ceph
queries, also from partially bootstrapped or terminated clusters, and
`diagnostics.CollectCrashMetadata` adds the
daemons' crash reports.

- Call it with a fresh context; a canceled test context cannot collect.
- Keep the report even when the error is not nil: it holds every
  observation that worked.
- `Complete` means every observation succeeded untruncated, not that Ceph is
  healthy.
- It runs no arbitrary command. For other queries, run them with
  `cluster.Ceph`. Review application logs in a report before sharing it:
  only known secrets are masked.

## Avoiding conflicts with fixture bookkeeping

The fixture records what it created and changed, and checks native state
before acting on it again. Native commands that change the same things make
later typed calls fail or `Restore` refuse to run, and because Ceph offers no
compare-and-swap for most of these changes, some conflicts go undetected.

| Native change | Conflicts with | Prefer |
| --- | --- | --- |
| `config set`/`config rm` on a key held by an `override.SetConfig` handle | That handle's `Restore` | `override.SetConfig` |
| `osd add-noout`/`osd rm-noout` on one owned OSD | `override.OSDFlagHandle.Restore` | `override.SetIndividualOSDNoOut` |
| `osd set`/`osd unset` of a global flag | `override.SetOSDFlag` | `override.SetOSDFlag` |
| `osd set-nearfull-ratio`, `set-backfillfull-ratio`, `set-full-ratio` | `override.SetFullRatios` | `override.SetFullRatios` |
| `mgr module enable`/`disable` | `override.SetMGRModule`; disabling `volumes` or `mirroring` breaks CephFS fixtures | `override.SetMGRModule` |
| `osd blocklist add`/`rm` of an entry a handle owns | `override.AddBlocklist` | `override.AddBlocklist` |
| Deleting, renaming or changing owned pools, their CRUSH rules or EC profiles | `CreatePool` descriptors, `Pool.Remove`, `Pool.Set*`, which check the native pool ID | `Pool.SetReplication`, `Pool.SetQuota`, `Pool.SetPGCount`, `Pool.SetPlacement`, `Pool.Remove` |
| `osd out`/`in`/`destroy`/`purge`, CRUSH edits for owned OSDs | `OSDContainer.SetIn`, `OSDContainer.Remove`, which check the OSD's UUID | `OSDContainer.SetIn`, `OSDContainer.Remove` |
| `auth` changes to identities created by `CreateClient`, or to daemon identities | `ClientConfig.UpdateCaps`, `ClientConfig.Remove`, daemon restarts | `ClientConfig.UpdateCaps`, `ClientConfig.Remove` |
| `mon add`/`mon remove`, editing `/etc/ceph/ceph.conf` in any container | MON membership and the `mon_host` bookkeeping | `AddMonitor`, `MonitorContainer.Remove`, `RefreshMonitorConfig` |
| `fs set max_mds`, `fs fail`, `fs rm` | `ScaleMDS`, `WaitReady`, `Filesystem.Remove` | `ScaleMDS`, `Filesystem.Remove` |
| `fs set session_timeout`/`session_autoclose` | `session.OverrideTimeouts` | `session.OverrideTimeouts` |
| `fs set refuse_client_session` | `session.OverrideRefusal`, and every fixture operation that opens a CephFS session | `session.OverrideRefusal` |
| `fs set max_file_size` | `Filesystem.OverrideMaxFileSize` | `Filesystem.OverrideMaxFileSize` |
| `fs required_client_features add`/`rm` of a feature a handle added | `session.OverrideRequiredFeatures`, which refuses to restore an owned feature that was removed outside it | `session.OverrideRequiredFeatures` |
| `fs subvolume`/`subvolumegroup` changes to owned subvolumes, snapshots or clones | `cephfs/subvolume` handles, which check native identity | The `cephfs/subvolume` functions and handles |
| `radosgw-admin` changes to fixture-created users, accounts or placement | `User.Info`, `User.Remove`, `account.Account` and `placement.Placement` methods such as `Placement.Apply`, which verify keys and identity | The typed RGW helpers of `rgw`, `rgw/account` and `rgw/placement` |
| `radosgw-admin key create`/`key rm` on keys that `User.CreateS3Key` or `CreateUser` created | Every owned-user operation, which refuses a changed or reappeared fixture key | `User.CreateS3Key`, `S3Key.Revoke`; keys added natively are left alone |
| `radosgw-admin role`, `role-policy` or `role-trust-policy` changes to a role that `CreateRole` created | `Role.Remove`, which refuses a replaced or edited role and leaves it as it is | `Gateway.CreateRole`, `Role.Remove`; put the role back as created before `Remove` |
| `radosgw-admin ratelimit set`/`enable`/`disable` on a user or bucket scope held by a rate-limit handle | `User.OverrideRateLimit`, whose `Restore` refuses an outside edit | `User.OverrideRateLimit` |
| `radosgw-admin period`/`zone`/`zonegroup` edits in a multisite fixture | `AddZone`, `RemoveZone`, `SyncGroup.Apply` | Typed topology calls, one at a time |
| `rbd mirror pool enable`/`peer` changes on a mirrored pool | `rbdmirror.Container` operations, which compare captured policies | `rbdmirror.Container` methods, `RebootstrapPeer` |
| Messenger mode and bind options with `MessengerV2Secure` | The fixed bootstrap policy; `override.SetConfig` refuses them | Choose `NetworkConfig.WithMessengerMode` at `Run` |
| `docker stop`, `docker pause`, `docker network disconnect` on owned containers | Pause and interruption tracking, `Terminate` order | `Stop`/`Start`, `fault.Pause`, `InterruptNetwork` |

Resources you create natively (pools, images, users, buckets, CRUSH rules)
are not owned by the fixture: typed removal helpers refuse them, and they
disappear with the cluster. For changes you want undone within a test, prefer
the [`override`](override.md) helpers (`override.SetConfig`,
`override.SetOSDFlag` and the others), which record the original state and
refuse to overwrite outside edits.

## Related APIs

- [`ceph`](cluster.md): `Ceph`, `RunNativeCommand`, `ControlContainer`, `ClientContainer`, `WithClient`, `CreateClient`, `ConnectionConfig`.
- [Contexts, ownership and cleanup](contexts-and-cleanup.md): `Restore` semantics and partial failures.
- [`diagnostics`](ceph-diagnostics.md): `Collect`, `CollectCrashMetadata`, `CollectProcessLog`, `CollectManagerRefusals`, `Redact`.
- [`finalize`](ceph-finalize.md): `TerminateOnCleanup`, which writes both reports into a failure archive.
- [`override`](override.md): `SetConfig` and the other restorable changes.
- [`rbd/mirror`](rbd-mirror.md), [`cephfs/mirror`](cephfs-mirror.md), [`rgw`](rgw.md) and [`rgw/multisite`](rgw-multisite.md): the setup clients and typed observers above.
