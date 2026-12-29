# Snapshot clones, consistency and schedules

Use the [shared setup and helpers](cephfs.md) for these examples.

## Restore a subvolume from a snapshot clone

A test of a restore or migration feature needs a point-in-time copy that the
SUT can mount as an ordinary subvolume. `Subvolume.CreateSnapshot` freezes the
data, and `Snapshot.Clone` copies it into a new subvolume asynchronously;
`Clone.Wait` returns the new subvolume once Ceph finished copying.

```go
const putFile = `import cephfs, os, sys
fsname, path, data = sys.argv[1], sys.argv[2], sys.argv[3]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=fsname.encode())
try:
    fd = fs.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    fs.write(fd, data.encode(), 0)
    fs.fsync(fd, 0)
    fs.close(fd)
finally:
    fs.shutdown()
`
const getFile = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
try:
    fd = fs.open(sys.argv[2], os.O_RDONLY)
    print(fs.read(fd, 0, 1 << 20).decode())
    fs.close(fd)
finally:
    fs.shutdown()
`

// fs and client as in "Mount a filesystem with libcephfs in a client container".
source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "orders"})
if err != nil {
	t.Fatal(err)
}
mustExec(t, client, "python3", "-c", putFile, fs.FilesystemName, source.Path+"/ledger", "v1")
snapshot, err := source.CreateSnapshot(ctx, "before-migration")
if err != nil {
	t.Fatal(err)
}
mustExec(t, client, "python3", "-c", putFile, fs.FilesystemName, source.Path+"/ledger", "v2")

clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "orders-restored"})
if err != nil {
	t.Fatal(err) // a non-nil clone returned with an error is for inspection only
}
restored, err := clone.Wait(ctx)
if err != nil {
	status, _ := clone.Status(ctx)
	t.Fatalf("clone: %v (status %+v)", err, status)
}
// Hand restored.Path to the SUT, then check what it reads.
if got := mustExec(t, client, "python3", "-c", getFile, fs.FilesystemName, restored.Path+"/ledger"); got != "v1" {
	t.Fatalf("restored ledger holds %q", got)
}
```

Notes:

- `snapshot.Path` is the frozen data directory; a client can read the
  snapshot there without a clone.
- `Clone.Wait` waits within the cluster startup timeout or the caller's
  earlier deadline; a timeout leaves cloning running. A failed or canceled
  clone returns promptly and keeps its partial data until
  `Clone.RemovePartial`.
- `Clone.Watch` reports native state and progress while the clone runs, so a
  test can `Cancel` it or inject a fault mid-copy. Stopping the watch never
  cancels the clone.
- Ceph copies the snapshot's quota and layout. `CloneConfig.DataPool` selects
  another data pool and then clears the inherited RADOS namespace.

## Test a service at the clone limit

Use a dedicated cluster with one MGR and no other clone jobs.
Ceph counts outstanding clones across filesystems, so even a request on a second filesystem can hit the limit.
On Reef 18.2.4 and later, run the test twice, changing only `snapshot_clone_no_wait`.
Quincy and earlier Reef patches always queue requests at the limit.
On those releases omit the option and check only the queueing case.

1. Prepare a source snapshot for a fixture clone A and a valid snapshot for the service to clone to B.
   Check with `subvolume.Names` that each target name is absent in its group.
2. Apply these settings with `override.SetConfig` and `Section: "mgr"`.
   Before checking each error, register a `t.Cleanup` callback for any non-nil handle.
   Have it call `Restore` with a fresh timeout and report any error.
   This restores settings in reverse order even if setup stops halfway.
   `ceph.Observer.Configuration` shows the stored policy, which can differ from the running MGR's effective settings.

   - Set `mgr/volumes/max_concurrent_clones` to `1`.
   - Set `mgr/volumes/snapshot_clone_delay` to `30` seconds.
   - Where available, set `mgr/volumes/snapshot_clone_no_wait` to `true` for refusal and `false` for queueing.

3. Submit A with `Snapshot.Clone`.
   Check that `Clone.Status` reports `pending` and that `subvolume.SnapshotInfo` lists A in `PendingClones`.
   The delay gives you time to submit B while A is pending.
   Avoid `pause_cloning` here because an idle worker on Tentacle can miss the pause when a clone arrives.
4. Have the service submit B immediately and check that A is still pending afterward.
   If the window closed, the run cannot establish how the service handles the limit.

| `snapshot_clone_no_wait` | What to verify for B |
| --- | --- |
| `true` | The clone command reports `EAGAIN` and a successful `subvolume.Names` read still omits B. For a Go control request, use `errors.As(err, &failure)` with `var failure *ceph.NativeFailure` and check `failure.Errno == "EAGAIN"`. |
| `false` or option unavailable | The request succeeds, B appears in the listing and `ceph fs clone status` reports `pending`. Allow time for B's own delay after A finishes, then check for `complete`. |

[`EAGAIN` also occurred with both requests on the same snapshot](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1362#issuecomment-7694093319) on 20.2.5 and 21.2.0.
In [two runs across filesystems on 20.2.5](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1362#issuecomment-7695703961), B was refused or queued according to the setting, yet [progress was empty in both runs](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1361#issuecomment-7695703519).
Pending targets can still be in the delay, so neither their count nor an empty progress report tells you how many workers are copying or whether the next request will succeed.

To check recovery after refusal, wait for `Clone.Cancel` on A to succeed, then verify that Ceph accepts B with the same settings.
Budget for the remaining delay in the cancellation deadline.
In [tests on 19.2.7, 20.2.5 and 21.2.0](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1361#issuecomment-7743224582), native cancellation blocked through the delay and the first submission after observing `canceled` and source release succeeded.

After a submission timeout or lost reply, admission is uncertain.
Check the target listing, native clone status and source snapshot references before retrying or cleaning up.
A descriptor returned with a submission error is for inspection only.

Before restoring the settings, use a fresh bounded context to finish or cancel accepted jobs.
Remove completed subvolumes and use `Clone.RemovePartial` for failed or canceled targets owned by the fixture.
Tear down the dedicated cluster if ownership remains uncertain.

## Take a consistent snapshot of several subvolumes

Snapshots are taken one subvolume at a time and do not pause writers. To get one
checkpoint across several subvolumes, quiesce them, take the snapshots and
release.

```go
// fs as in "Mount a filesystem with libcephfs in a client container".
var members []*subvolume.Subvolume
for _, name := range []string{"orders", "payments"} {
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	members = append(members, volume)
}
// ... the SUT writes to both subvolumes ...

set, err := quiesce.Start(ctx, fs, members,
	quiesce.Config{Timeout: 20 * time.Second, Expiration: time.Minute})
if err != nil {
	// A non-nil set may exist after an uncertain creation; Ceph releases it
	// when Expiration passes.
	t.Fatal(err)
}
for _, volume := range members {
	if _, err := volume.CreateSnapshot(ctx, "checkpoint-1"); err != nil {
		t.Fatal(err) // Expiration resumes I/O even if the test stops here.
	}
}
if err := set.Release(ctx); err != nil {
	// The set expired, timed out or was changed: the snapshots are not a
	// consistent checkpoint.
	t.Fatal(err)
}
```

Notes:

- `quiesce.Start` returns once every member is `QUIESCED`, within `Timeout`.
  Choose `Expiration` longer than the snapshot step. While the set is
  `QUIESCED`, client I/O on the members is paused.
- `set.Status(ctx)` shows the state without extending the expiration, and
  `set.Watch` reports when the set stops being `QUIESCED`. An event is a
  sample, not a lease: `Release` stays the consistency result.
- Members must be subvolumes that `subvolume.Create` created on `fs`. Native
  sets can overlap paths; releasing this set does not cancel another.

## Take scheduled snapshots

An application that lists, reads or prunes scheduled snapshots needs the MGR
`snap_schedule` module to take them while the SUT runs. `snapschedule.Add`
adds a schedule with its retention to one directory and returns a `Lease`.
The module is not enabled by default, and enabling it restarts the active MGR,
so the test waits until the module answers before adding the schedule.

```go
cluster, err := cephfs.Run(ctx, cephImage)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]
if _, err := override.SetMGRModule(ctx, cluster.Container, "snap_schedule", true); err != nil {
	t.Fatal(err)
}
// Schedules in minutes need this module option.
if _, err := override.SetConfig(ctx, cluster.Container, ceph.ConfigSetting{
	Section: "mgr", Name: "mgr/snap_schedule/allow_m_granularity", Value: "true",
}); err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster.Container)
if err != nil {
	t.Fatal(err)
}
readyCtx, cancel := context.WithTimeout(ctx, 15*time.Minute)
defer cancel()
for {
	status, err := observer.ManagerStatus(readyCtx)
	if err == nil && status.Available {
		_, err = cluster.Ceph(readyCtx, "fs", "snap-schedule", "list", "/", "--fs", fs.FilesystemName, "--format", "json")
		if err == nil {
			break
		}
	}
	select {
	case <-readyCtx.Done():
		t.Fatalf("snap_schedule readiness: %v (last error %v)", readyCtx.Err(), err)
	case <-time.After(time.Second):
	}
}

lease, err := snapschedule.Add(ctx, fs, snapschedule.Config{
	Path: "/", Repeat: "1m", Retention: map[string]int{"n": 3},
})
if lease != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := lease.Restore(ctx); err != nil {
			t.Error(err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}

// ... the SUT runs against the filesystem ...
watch, err := lease.Watch(ctx, ceph.WatchConfig{Interval: 10 * time.Second})
if err != nil {
	t.Fatal(err)
}
defer watch.Stop() // before Restore
pruned := false
for event := range watch.Events() {
	if event.Kind == ceph.WatchGap {
		continue
	}
	if event.Payload.Pruned >= 1 {
		pruned = true
		break
	}
}
if !pruned {
	t.Fatalf("watch ended before the module pruned a snapshot: %v", watch.Stop())
}
snapshots, err := lease.Snapshots(ctx) // "scheduled-..." names, oldest first
if err != nil {
	t.Fatal(err)
}
t.Logf("scheduled snapshots: %v", snapshots)
```

Notes:

- `Lease.Watch` reports aggregate progress (active state, created and pruned
  counts, first and last snapshot times, retention), only on change. Two runs
  between reads are one event, and nothing says why the module deactivated a
  schedule. List the snapshots themselves with `Lease.Snapshots`.
- `Lease.Restore` removes the retention rules and the schedule the lease
  added; the snapshots stay. Keep a non-nil lease returned with an error and
  restore it, because the schedule may have been added before a reply was
  lost.
- `Add` refuses a disabled module, a directory that already has a schedule
  and a second lease of the same directory. The module keeps retention per
  directory, and rules a new schedule would inherit are refused.
- `Lease.Snapshots` runs libcephfs in the client container, which needs the
  Python `cephfs` binding.
