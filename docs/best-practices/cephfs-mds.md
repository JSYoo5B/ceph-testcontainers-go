# MDS failover, read-only operation and file size limits

Use the [shared setup and helpers](cephfs.md) for these examples.

## Fail over an MDS and replace a stopped MDS

With one active and one standby daemon, stopping the active daemon makes the
standby take rank 0. The test then either restarts the old daemon or retires it
and creates a new one. `cephfs/expect` states the takeover: rank 0 is up:active
on an owned daemon whose GID differs from the stopped one.

```go
cluster, err := cephfs.Run(ctx, cephImage,
	cephfs.WithFilesystems(cephfs.Config{ActiveMDS: 1, StandbyMDS: 1}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]

baseline, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
holder := baseline.Active[0]
var stopped *cephfs.MDS
for _, mds := range fs.MDSs() {
	if mds.DaemonName == holder.Name {
		stopped = mds
	}
}
timeout := 10 * time.Second
if err := stopped.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
// Fail the old GID now instead of waiting for mds_beacon_grace.
if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(holder.GID, 10)); err != nil {
	t.Fatal(err)
}
want := expect.MDSs{
	FilesystemID: baseline.FilesystemID,
	Ranks:        []expect.MDSRank{{Rank: 0, NotGID: holder.GID}},
	Owned:        true,
	Exact:        true,
}
var last expect.MDSEvaluation
for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
	status, err := fs.MDSStatus(ctx)
	if err == nil {
		last, err = want.Evaluate(*status)
	}
	if err == nil && last.Matched {
		break
	}
	if time.Now().After(deadline) {
		t.Fatalf("no takeover: %v (last error %v)", last, err)
	}
}
// Clients can mount again. WaitReady would fail now: standby capacity is missing.

// Option 1: restart the old daemon; it rejoins as a standby with a new GID.
//     err = stopped.Start(ctx)
// Option 2: retire it and let ScaleMDS start a daemon with a new name.
if err := stopped.RemoveStopped(ctx); err != nil {
	t.Fatal(err)
}
if err := fs.ScaleMDS(ctx, 1, 1); err != nil {
	t.Fatal(err)
}
if err := fs.WaitReady(ctx); err != nil {
	t.Fatal(err)
}
```

Notes:

- A match proves only what that one FSMap reported. A rank still in replay,
  reconnect or rejoin is not up:active and fails as `inactive`; up:active does
  not prove that clients reconnected. Mount a new client to check.
- To assert the restarted daemon as well, add
  `Standby: &expect.MDSStandbys{Count: 1, Daemons: []expect.MDSDaemon{{Name: holder.Name, NotGID: holder.GID}}}`.
- To react to the topology while the SUT runs, `fs.WatchMDSs` sends each
  change of `MDSStatus` on a channel. Receive its baseline before you stop the
  daemon. The non-nil `Payload` of each event can be evaluated with the same
  expectation; a gap has a nil `Payload`.
- With `StandbyReplay: true` the follower takes over faster because it already
  replays the active daemon's journal; a restarted daemon rejoins as the new
  follower.

When the filesystem has a single MDS and no standby, nothing can take over. The
filesystem is unavailable: Ceph reports `FS_WITH_FAILED_MDS` and `FS_DEGRADED`
(warning) and `MDS_ALL_DOWN` (error), and new mounts fail after
`client_mount_timeout` with errno 110. `MDS.StartReplacement` starts a new daemon
for the failed rank:

```go
fs := cephfs.Filesystems(cluster.Container)[0] // 1 active, 0 standby
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
old := fs.MDSs()[0]
timeout := 10 * time.Second
if err := old.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
// Without a standby Ceph may keep a dead daemon registered as laggy.
if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(status.Active[0].GID, 10)); err != nil {
	t.Fatal(err)
}
replacement, err := old.StartReplacement(ctx)
if err != nil {
	t.Fatal(err) // a non-nil replacement stays owned by the cluster
}
if err := old.RemoveStopped(ctx); err != nil {
	t.Fatal(err)
}
if err := fs.WaitReady(ctx); err != nil {
	t.Fatal(err)
}
t.Logf("rank 0 is now mds.%s", replacement.DaemonName)
```

The old daemon's Cephx key stays in the cluster. Files written before the
failure are readable through the new daemon. `StartReplacement` is for a
filesystem with one active rank and no standby.
It starts from the image of the old daemon unless
`cephfs.MDSOptions.WithImage` names another. With a standby, use `fs.AddMDS`
instead. See
[One daemon from another image](../guides/releases-and-images.md#one-daemon-from-another-image).

Instead of a replacement, the same container can be started again with
`old.Start(ctx)` after `mds fail`. The restarted daemon takes rank 0 with a
new GID, and a client that stayed mounted reconnects: its session keeps the
same client ID, PID and address, and a file it opened before the failure keeps
working. See [MDS sessions](../guides/messenger-client-fixtures.md#mds-sessions).

## Make the MDS read-only

A metadata server that hits a metadata-pool write error goes read-only: it
keeps its rank and answers reads, and refuses metadata mutations with `EROFS`
(errno 30). `MDS.ForceReadOnly` puts one owned daemon in that state without
touching a pool, so the test can check how the SUT reports read-only storage
and whether it recovers once another process takes the rank.

```go
const readOnlyProbe = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
path, payload = '/kept', b'kept bytes'
if sys.argv[2] == 'seed':
    fd = fs.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    fs.write(fd, payload, 0)
    fs.fsync(fd, False)
    fs.close(fd)
fd = fs.open(path, os.O_RDONLY)
assert fs.read(fd, 0, len(payload)) == payload
fs.close(fd)
result = 'writable'
try:
    fd = fs.open(path, os.O_WRONLY)
    fs.write(fd, payload, 0)
    fs.fsync(fd, False)
    fs.close(fd)
except cephfs.Error as e:
    result = 'errno %d' % abs(e.args[0])
fs.shutdown()
print(result)
`

cluster, err := cephfs.Run(ctx, cephImage,
	cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]
client := startClient(t, cluster)
if out := mustExec(t, client, "python3", "-c", readOnlyProbe, fs.FilesystemName, "seed"); out != "writable" {
	t.Fatalf("before the fault: %s", out)
}
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
holder := status.Active[0]
var active *cephfs.MDS
for _, mds := range fs.MDSs() {
	if mds.DaemonName == holder.Name {
		active = mds
	}
}
readOnly, err := active.ForceReadOnly(ctx)
if err != nil {
	t.Fatal(err) // the command may have reached the daemon
}
if out := mustExec(t, client, "python3", "-c", readOnlyProbe, fs.FilesystemName, "readonly"); out != "errno 30" {
	t.Fatalf("write on a read-only MDS: %s", out)
}

// There is no inverse command: only a new process ends the fault.
timeout := 10 * time.Second
if err := active.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(holder.GID, 10)); err != nil {
	t.Fatal(err)
}
replacement, err := readOnly.WaitReplaced(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("rank 0 moved from GID %d to mds.%s (GID %d)", holder.GID, replacement.Name, replacement.GID)
if out := mustExec(t, client, "python3", "-c", readOnlyProbe, fs.FilesystemName, "recovered"); out != "writable" {
	t.Fatalf("write after the replacement: %s", out)
}
```

Notes:

- The daemon must hold the only active rank of its filesystem as up:active.
  A standby, a filesystem with more ranks and a daemon that already reports
  `MDS_READ_ONLY` are refused before any change. The call returns once the MON
  health reports that daemon read-only.
- `MDSReadOnlyFault` has no `Restore`. Restarting the container with
  `active.Start` also ends the fault, under a new GID. `WaitReplaced` confirms
  that another owned GID holds the rank; it never replaces the process itself.
- The fault reproduces the result of a metadata-pool failure, not the failure:
  no pool or OSD is touched. A client that held write capabilities or buffered
  data before the fault is not covered; mount a new client for each phase.

## Limit the file size (EFBIG)

`fs.OverrideMaxFileSize` lowers the filesystem's `max_file_size`, so a write
or truncate that would make a file larger than the limit fails with `EFBIG`
(errno 27) while smaller files stay usable. The limit is filesystem-wide: it
is not a quota, does not count used capacity and does not shrink existing
files.

```go
const sizeProbe = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
fd = fs.open(sys.argv[2], os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
try:
    fs.write(fd, b'x' * int(sys.argv[3]), 0)
    print('written')
except cephfs.Error as e:
    print('errno', abs(e.args[0]))
finally:
    fs.close(fd)
    fs.shutdown()
`

// fs and client as in "Mount a filesystem with libcephfs in a client container".
limit, err := fs.OverrideMaxFileSize(ctx, cephfs.MinMaxFileSize) // 64 KiB, the native minimum
if limit != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = limit.Restore(ctx)
	})
}
if err != nil {
	t.Fatal(err)
}
// Each probe is a new process, so it mounts with the MDSMap that holds the limit.
big := strconv.Itoa(cephfs.MinMaxFileSize + 1)
if out := mustExec(t, client, "python3", "-c", sizeProbe, fs.FilesystemName, "/small", "4096"); out != "written" {
	t.Fatalf("4 KiB write under the limit: %s", out)
}
if out := mustExec(t, client, "python3", "-c", sizeProbe, fs.FilesystemName, "/big", big); out != "errno 27" {
	t.Fatalf("write past the limit: %s", out)
}
if err := limit.Restore(ctx); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", sizeProbe, fs.FilesystemName, "/big", big); out != "written" {
	t.Fatalf("write after restore: %s", out)
}
```

Notes:

- Clients check the limit from the MDSMap they hold, so mount the client under
  test after the call returns.
- One override per filesystem may be active. `Restore` refuses a value that is
  neither the applied nor the captured one, and a filesystem recreated under
  the same name. Keep a non-nil handle returned with an error, since a lost
  reply can leave the value changed.
