# Quiescing subvolumes

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/quiesce` to pause the
I/O of owned subvolumes as one native quiesce set, so that a test can take a
consistent checkpoint (for example a snapshot of each subvolume) while the
application under test keeps its clients connected. The subvolumes come from
[`cephfs/subvolume`](cephfs-subvolume.md); the package starts no container
and pauses no process. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Create the subvolumes** with `subvolume.Create(ctx, fs, cfg)` and let the
   SUT write to them.
2. **Start the set** with `quiesce.Start(ctx, fs, volumes, quiesce.Config{...})`.
   It creates a fresh set exclusively and returns once the members are
   `QUIESCED`, within `Timeout`; `Expiration` is the native safety timer.
3. **Take the checkpoint** while paused, for example `Subvolume.CreateSnapshot`
   on each member; `Set.Status` reads the set without renewing its timer, and
   `Set.Watch` reports when it stops being `QUIESCED`.
4. **Release** with `Set.Release`, which resumes I/O only at the version it
   confirmed, so an expired or outside-edited set is reported as an error.

```go
set, err := quiesce.Start(ctx, fs, []*subvolume.Subvolume{a, b}, quiesce.Config{Timeout: 20 * time.Second, Expiration: time.Minute})
released := false
if set != nil { // also when Start returned an error
	t.Cleanup(func() {
		if released {
			return
		}
		releaseCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := set.Release(releaseCtx); err != nil {
			t.Logf("the members stay paused until the set expires: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
for _, volume := range []*subvolume.Subvolume{a, b} {
	if _, err := volume.CreateSnapshot(ctx, "checkpoint"); err != nil {
		t.Fatal(err)
	}
}
if err := set.Release(ctx); err != nil {
	t.Fatal(err) // the checkpoint may not be consistent
}
released = true
```

Without the cleanup, a failed step leaves the I/O of the members paused until
`Expiration`.

## Watching the set

To notice that a checkpoint lost its pause while the SUT is still copying,
`set.Watch(ctx, cfg)` polls the set's native state in one goroutine and sends
changes of its state, version, timeout and expiration on one channel.
Receive the baseline before starting the copy. A read never renews the
expiration and never adopts a version, so `Release` still refuses a changed
set. A `RELEASED`, `EXPIRED`,
`TIMEDOUT`, `CANCELED` or `FAILED` state is the last event, and `Stop` then
returns nil: an expired set is an outcome in that event, not a watch error.
These end the watch with `ceph.ErrInvalidRequest` instead: a set that is
absent from the native quiesce database, changed or excluded members, a
version lower than one already seen (the set was recreated), a replaced
filesystem and cluster termination. A `QUIESCED` event is a sample, not a
lease: the set can expire right after it, so a missing event never proves a
consistent checkpoint, and `Release` stays the consistency result. The
lifecycle that every Watch shares (baseline, gaps, overflow and `Stop`) is in
[watching state](contexts-and-cleanup.md#watching-state).

## Concepts and limits

- Members must be confirmed subvolumes of `fs` that the subvolume package
  created; each one's native identity is checked before the set is created.
- An uncertain create can return a non-nil `Set` with an error. A lost
  create reply still permits `Release` if `Start` confirmed the QUIESCED
  version. A failed readback leaves an inspection-only handle. Later
  `Status` and `Watch` reads do not grant release authority. Native timers
  bound the pause on a running cluster, and termination disposes of the set. Never edit the set ID
  outside the fixture.
- Native sets can overlap paths; releasing this set does not cancel another.
  Set records stay in the native quiesce database until the cluster is
  disposed of.

## Related guides

See also [Contexts and cleanup](contexts-and-cleanup.md) and
[Errors](errors.md).
