# Scheduling snapshots

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule` to add a
snapshot schedule, with its retention, to a directory of an existing
filesystem through the MGR `snap_schedule` module, so that a test can check
how its application handles scheduled snapshots appearing and being pruned.
The filesystem stays in the [cephfs package](cephfs.md); the package starts
no container. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a filesystem** and enable the module with
   `override.SetMGRModule(ctx, cluster, "snap_schedule", true)`. The active
   MGR restarts to load it, and `SetMGRModule` checks membership, not command
   readiness: wait until the MGR map reports an available manager and a
   `snap-schedule list` of the filesystem succeeds (below). For a schedule in
   minutes, also set `mgr/snap_schedule/allow_m_granularity` to `true` with
   `override.SetConfig`. On Quincy 17.2.2 loading the module aborts the MGR, so
   schedules are [unsupported there](bug-compatibility.md#ceph_bug_55304).
2. **Add the schedule** with `snapschedule.Add(ctx, fs, snapschedule.Config{Path:
   "/data", Repeat: "1m", Retention: map[string]int{"n": 3}})`. It returns a
   `Lease`.
3. **Run the SUT** while the module takes `scheduled-…` snapshots.
4. **Observe** with `Lease.Status` (the module's counts and times),
   `Lease.Watch` (their changes), `Lease.Snapshots` (the names in the
   directory's `.snap` that start with `scheduled-`) and
   `Lease.SnapshotListing` (all names with the schedule state they belong to).
5. **Restore** with `Lease.Restore`, which removes the retention rules and the
   schedule the lease added; the snapshots stay.

```go
observer, err := ceph.Observe(cluster)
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
		t.Fatalf("snap_schedule readiness: %v (manager available: %t, last probe error: %v)", readyCtx.Err(), status.Available, err)
	case <-time.After(time.Second):
	}
}
lease, err := snapschedule.Add(ctx, fs, snapschedule.Config{Path: "/", Repeat: "1m", Retention: map[string]int{"n": 3}})
if lease != nil {
	defer lease.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
snapshots, err := lease.Snapshots(ctx)
```

## Watching the schedule

`lease.Watch(ctx, cfg)` polls the module's status of the lease's schedule in
one goroutine and sends an event when its active state, its created or pruned
count, its first or last snapshot time or the directory's retention changes.
This is aggregate progress, emitted only on change, not a per-snapshot event
history: two runs between reads are one event, a read equal to the previous
one is none, and nothing says why the module deactivated a schedule. List the
snapshots themselves with `Lease.Snapshots`. A deactivated schedule is a change, not the end of the
watch, since the module can activate it again. The watch has no terminal
state; these end it with `ceph.ErrInvalidRequest`: `Restore`, a schedule the
module no longer lists (even if added again with the same path and repeat),
another schedule of the directory with the lease's repeat, a removed or
replaced filesystem and cluster termination. A lease whose add was never
confirmed cannot be watched; restore it. Stop the watch before `Restore` too.
The lifecycle that every Watch shares (baseline, gaps, overflow and `Stop`) is
in [watching state](contexts-and-cleanup.md#watching-state).

## Checking which snapshots are kept

A status read and a listing on their own can straddle a run of the module.
`lease.SnapshotListing(ctx)` lists the names between two status reads and
returns them with that status, the filesystem ID and the directory's inode.
Handle its errors by what they allow:

- `ceph.ErrSampleChanged`: the schedule or the directory changed during the
  listing. List again.
- `ceph.ErrInvalidRequest`: the listing cannot be tied to this lease. The
  lease was restored, its schedule or filesystem was removed or replaced, or
  the directory has another schedule, of any repeat.
- Any other error: a read failed or was incomplete, or the path is no longer a
  directory itself, such as a symlink. It says nothing about the snapshots.

Pass the listing and the states from `Lease.Watch` to
[`expect.SnapshotRetention`](cephfs-expect.md#scheduled-snapshot-retention) to
check that the newest N snapshots are the ones kept.

## Concepts and limits

- `Add` never enables the module; a disabled module, a directory that already
  has a schedule and a second lease of the same directory are refused with
  `ceph.ErrInvalidRequest`.
- The module keeps retention per directory: every schedule of the directory
  shares it, and it stays after the last schedule is removed. Rules a new
  schedule would inherit are refused after the schedule was added, with a
  lease that removes it.
- Keep a non-nil lease returned with an error and restore it: the schedule may
  have been added before a reply was lost. `Restore` reads the directory back
  on every call and resumes where an earlier call stopped.
- A lease's `Path`, `Repeat`, `Start` and `Retention` fields are copies of the
  request. Its operations and `Restore` use the schedule and rules that `Add`
  recorded, so editing the fields retargets nothing.
- A lease is bound to the filesystem it was added on: after that filesystem
  is removed or replaced, even by one of the same name, every lease operation
  is refused.
  Before removing the filesystem, restore every lease and have the SUT remove any schedules it added.
  On Squid 19.2.5 and 19.2.6, a new filesystem with the same name can inherit those schedules.
- The period letters mean the same on every release: `m` is minutes and `M` is months.
  Quincy 17.2.0 to 17.2.7 and Reef 18.2.0 to 18.2.2 swap the two natively; `Add` translates them by the release of the active MGR, and `Status` and `Watch` report the documented letters.
  The module keeps the letters that `Add` sent, and stores the interval in seconds beside them. When an MGR from the other side of that change becomes active, `Status.Schedule` can name another unit, but the timer keeps the stored interval: do not derive the interval from `Status` then. A retention rule in `m` or `M` does stand for the other unit, because pruning reads the letter. `Restore` still removes the schedule and its rules.
  `Status.Raw` keeps the module's own letters.
  A `Repeat` in months or years returns `ceph.ErrUnsupported` before any change on these patches, because their module has no such repeat.
- Lease identity uses the native repeat, start and creation timestamp. Ceph
  records creation at one-second resolution. An external remove and re-add
  with the same repeat and start within that second is indistinguishable to
  Watch and Restore. Keep external schedule writers off a leased path until
  Restore finishes, including between observations.
- `Snapshots` and `SnapshotListing` need the Python `cephfs` binding and a new
  client session; see
  [Operations that open a CephFS session](cephfs.md#operations-that-open-a-cephfs-session).

## Related guides

See also [Contexts and cleanup](contexts-and-cleanup.md) and
[Errors](errors.md).
