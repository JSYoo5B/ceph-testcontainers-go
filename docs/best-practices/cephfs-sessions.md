# Eviction, dropped messages and session refusal

Use the [shared setup and helpers](cephfs.md) for these examples.

## Evict a frozen client

A client that stops responding keeps its session and capabilities until the MDS
gives up on it. Freezing the client container with `fault.Pause` reproduces
this. With limits shortened by `session.OverrideTimeouts`, the test can observe
the eviction, the blocklist entry and the loss of unsynced data.

```go
// The holder writes "durable" and syncs it, then caches "-volatile" without
// syncing, publishes its client ID and waits.
const holderScript = `import cephfs, os, sys, time
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
fd = fs.open('/held', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
fs.write(fd, b'durable', 0)
fs.fsync(fd, 0)
fs.write(fd, b'-volatile', 7)
with open('/tmp/holder-id', 'w') as out:
    out.write(str(fs.get_instance_id()))
time.sleep(3600)
`
const readerScript = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=sys.argv[1].encode())
fd = fs.open('/held', os.O_RDONLY)
print(fs.read(fd, 0, 64).decode())
fs.close(fd)
fs.shutdown()
`

// cluster and fs as in "Mount a filesystem with libcephfs in a client container".
findSession := func(id string) *session.Session {
	sessions, err := session.List(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if strconv.FormatUint(s.ID, 10) == id {
			return &s
		}
	}
	return nil
}

change, err := session.OverrideTimeouts(ctx, fs, session.Limits{
	Timeout: 30 * time.Second, Autoclose: time.Minute,
})
if change != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = change.Restore(ctx)
	})
}
if err != nil {
	t.Fatal(err)
}

held := startClient(t, cluster)
mustExec(t, held, "sh", "-c", `nohup python3 -c "$1" "$2" >/tmp/holder.log 2>&1 &`,
	"sh", holderScript, fs.FilesystemName)
var id string
for deadline := time.Now().Add(time.Minute); id == ""; time.Sleep(200 * time.Millisecond) {
	if time.Now().After(deadline) {
		t.Fatal(mustExec(t, held, "cat", "/tmp/holder.log"))
	}
	id = mustExec(t, held, "sh", "-c", "cat /tmp/holder-id 2>/dev/null || true")
}
target := findSession(id)
if target == nil {
	t.Fatal("holder has no session")
}

pause, err := fault.Pause(ctx, cluster.Container, held)
if pause != nil {
	t.Cleanup(func() { _ = pause.Resume(context.Background()) })
}
if err != nil {
	t.Fatal(err)
}

// The reader needs the frozen holder's capabilities, so the MDS evicts the
// holder as soon as Timeout passes. The reader gets only the synced bytes.
other := startClient(t, cluster)
if got := mustExec(t, other, "python3", "-c", readerScript, fs.FilesystemName); got != "durable" {
	t.Fatalf("reader got %q", got)
}
for deadline := time.Now().Add(2 * time.Minute); findSession(id) != nil; time.Sleep(2 * time.Second) {
	if time.Now().After(deadline) {
		t.Fatal("the MDS kept the frozen client's session")
	}
}
observer, err := ceph.Observe(cluster.Container)
if err != nil {
	t.Fatal(err)
}
entries, err := observer.BlocklistEntries(ctx)
if err != nil {
	t.Fatal(err)
}
if !slices.ContainsFunc(entries, func(e ceph.BlocklistEntry) bool { return e.Address == target.Address }) {
	t.Fatalf("%s is not blocklisted", target.Address)
}
if err := pause.Resume(ctx); err != nil {
	t.Fatal(err)
}
```

What to expect:

| Situation | Eviction |
| --- | --- |
| Another client wants the capabilities | After about `Timeout` (30 s here). The waiting client blocks until then. |
| Nobody wants them | After about `Autoclose` (60 s here). The session stays `open` meanwhile. |

After `Resume`, the holder's old session fails with `ESHUTDOWN` (errno 108); a
new mount from the same container gets a new client ID and works. The blocklist
entry expires by itself (one hour by default) and is not removed by `Restore`.
To test eviction without blocklisting, set `mds_session_blocklist_on_timeout`
to `false` with `override.SetConfig` (section `mds`).

Notes:

- Both limits are MDSMap settings of one filesystem, so `override.SetConfig`
  cannot change them. Each must be a whole number of seconds and at least
  30 seconds.
- `session.List` reports a client once per rank and includes the fixture's
  own short-lived libcephfs probes. Match your client by `Session.ID`;
  `Session.Address` has the form blocklist entries use.
- `session.Watch(ctx, fs, ceph.WatchConfig{}, target.ID)` reports the selected
  sessions as they appear, change state or disappear. Receive its baseline
  before the pause. A removal means only that the MDS no longer lists the
  session; read the blocklist separately.

## Keep an MDS active while it drops client messages

Pausing or stopping an MDS stops its beacons, so the MON marks it failed and a
standby takes over. To test a client against an MDS that stays `up:active` but
does not answer, enable the
messenger option `ms_blackhole_client` on that daemon. The MDS keeps talking to
the MON, no failover happens, and new client sessions cannot open. See
[Fault injection](../guides/fault-injection.md) for the other messenger options.

The standby gives the MON a replacement if the active daemon fails.

```go
const mountProbe = `import cephfs, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '5')
try:
    fs.mount(filesystem_name=sys.argv[1].encode())
    print('mounted')
except cephfs.Error as e:
    print('failed', abs(e.args[0]))
finally:
    fs.shutdown()
`

cluster, err := cephfs.Run(ctx, cephImage,
	cephfs.WithFilesystems(cephfs.Config{ActiveMDS: 1, StandbyMDS: 1}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]
client := startClient(t, cluster)
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
active := status.Active[0]
hold, err := override.SetConfig(ctx, cluster.Container, ceph.ConfigSetting{
	Section: "mds." + active.Name, Name: "ms_blackhole_client", Value: "true",
})
t.Cleanup(func() { _ = hold.Restore(context.Background()) })
if err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "failed 110" {
	t.Fatalf("mount against a silent MDS: %s", out)
}
after, err := fs.MDSStatus(ctx)
if err != nil || len(after.Active) != 1 || after.Active[0].Name != active.Name || after.Active[0].GID != active.GID {
	t.Fatalf("the MDS was replaced: %+v %v", after, err)
}
if err := hold.Restore(ctx); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "mounted" {
	t.Fatalf("mount after restore: %s", out)
}
```

Notes:

- Use a new client process for each phase. The effect on sessions that were
  already open is not covered by this recipe.
- Never set `ms_blackhole_client` on the MON, the MGR or the `client` section:
  the fixture's own CLI is a client, so `override.SetConfig` and `Restore` would
  hang.
- `ms_inject_delay_type`, `ms_inject_delay_probability` and
  `ms_inject_delay_max` add random delays instead of dropping messages.

## Refuse new client sessions

To test how the SUT handles an MDS that rejects new clients while existing ones
keep working, `session.OverrideRefusal` sets the filesystem's
`refuse_client_session` flag. A client that mounts afterwards fails with
`EPERM` (errno 1) and gets no session; a client mounted before keeps working.

```go
// fs and client as in "Mount a filesystem with libcephfs in a client container",
// mountProbe as in "Keep an MDS active while it drops client messages".
refusal, err := session.OverrideRefusal(ctx, fs)
if refusal != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = refusal.Restore(ctx)
	})
}
if err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "failed 1" {
	t.Fatalf("mount while sessions are refused: %s", out)
}
if err := refusal.Restore(ctx); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "mounted" {
	t.Fatalf("mount after restore: %s", out)
}
```

Notes:

- While the flag is set, every new session is refused, including the fixture's
  own libcephfs probes (pin reads, clone checks, snapshot schedule listings)
  and sessions the MGR `volumes` module opens. Restore it before those
  operations.
- Do not restart, fail or replace an MDS during the refusal unless the test
  wants to lose its clients: an open session that must reconnect is refused
  like a new one, the MDS drops it and blocklists the client.
- On a filesystem that already refuses new sessions, `OverrideRefusal` returns
  an error and no handle.
- To refuse only clients that lack a client feature,
  `session.OverrideRequiredFeatures(ctx, fs, "metric_collect")` adds the
  feature to `required_client_features`: a client that does not advertise it
  fails to mount with `EPERM`, and an open session that lacks it is evicted.
  `Restore` removes only the features the handle added; an evicted session
  stays closed and its blocklist entry stays.

## Test a client waiting for a file lock

Use two independent CephFS clients and check the result at the client making the blocking call.

1. Have the first client take an exclusive `flock` and signal when it holds the lock.
2. Have the service request a blocking exclusive lock on the same inode.
   Signal when the service starts the call and record its result separately so the test can still release the first lock.
3. Check that the call has not returned while the first client holds the lock.
   Release the lock and require the same call to succeed within the test deadline.
4. Release the service's lock and close both clients, including on test failure.

An MDS request can provide context, but its presence, disappearance or the total request count cannot establish either client outcome.
In a [separate quiesce experiment on Ceph 20.2.5](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1336#issuecomment-7695575731), the MDS reported six in-flight operations while a quiesce set blocked two kernel writers.

If you inspect `dump_ops_in_flight`, call `fs.MDSStatus(ctx)` before and after the read and compare the active daemon's GID for that rank.
Discard the sample if either check fails or the GID changes, and start a new observation after a takeover.
Select the request by client entity and transaction ID (TID).
Check its inode, operation and wait stage against the [native flock example](../guides/messenger-client-fixtures.md#mds-sessions).
Description wording can vary across releases.
Treat an unreadable, truncated or redacted dump as inconclusive and keep raw dumps out of shared evidence because they can contain paths.
