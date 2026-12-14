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
	if event.Status.Pruned >= 1 {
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
