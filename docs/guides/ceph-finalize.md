# Post-test checks and cleanup

Import `github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize` alongside `ceph` to
end a test's dedicated cluster on one ordered cleanup path: post-test checks,
verification of the daemons' log lines and new crashes against expected
events, a failure archive of diagnostics, crash metadata and selected kernel
client fixtures when the test has failed, caller cleanups, then `Terminate`. Nothing in this package is needed to
run a cluster: a cluster terminated with `testcontainers.CleanupContainer`
needs nothing from finalize. See
[fixture responsibilities](../concepts/api-purpose.md) for where this
fits.

## Order of use

1. **Start a cluster** with `ceph.Run`.
2. **Register finalization** with `finalize.TerminateOnCleanup(t, cluster, config)`
   right after `Run`, instead of another cleanup that terminates the cluster.
   A partially started cluster returned with an error is still finalized.
3. **Add steps** to the returned `Finalization`:

   | Step | Method |
   | --- | --- |
   | A post-test check | `Check`, for example [deep-scrubbing one pool](../best-practices/verification-and-diagnostics.md#deep-scrub-one-pool-at-cleanup) |
   | Log and crash expectations for the test window | `Verify` |
   | A packet capture to settle (metadata, or with its raw file) | `Capture`, `CaptureWithFile` |
   | An `override.SetDebugLevel` window to record in the manifest | `TrackDebugLevel` |
   | A kernel RBD mapping or CephFS kernel mount whose state the archive keeps | `CollectKernelClient` |
   | The removal of a caller-owned client the archive should still see | `Cleanup` |

4. **Run the SUT.** The registered cleanup does the rest.
   To verify phases around a planned restart, call `Finish(ctx)` on the first verification before stopping the daemon.
   After recovery, call `Verify` with a new name.
   [Verification windows](ceph-operations.md#verify) explains what the two observations leave uncovered.

```go
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := ceph.Run(ctx, image)
finalization, ferr := finalize.TerminateOnCleanup(t, cluster, finalize.Config{Archive: true})
if err != nil { // a partially started cluster is still finalized
	t.Fatal(err)
}
if ferr != nil {
	t.Fatal(ferr)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
finalization.Check("pool still clean", observer.WaitForClean)
```

## Concepts and limits

- The cleanup runs, in this order: the checks in registration order, the
  settlement of registered captures, the failure archive (only when the test
  has failed by then), the cleanups in reverse registration order, then
  `Terminate`. A check or a capture settlement that fails the test triggers
  the archive too; a cleanup that fails when nothing had failed before
  triggers an archive of what still runs.
  If Terminate fails first, Archive writes only a bounded manifest in a separate directory.
  No collector runs after termination, and a failed earlier archive attempt is never retried as this record.
- Test cleanups registered after `TerminateOnCleanup` run before all of this,
  as Go runs cleanups last-in first-out. Route the removal of clients the
  archive should see through `Cleanup`.
- Every phase uses a fresh context with its own cooperative timeout in `Config`
  (`CheckTimeout`, `ArchiveTimeout`, `CleanupTimeout`), because the test's
  context has ended. Check, collection and storage errors never skip the
  cleanups or `Terminate`. A check's error and `Terminate`'s error fail the
  test; collection and storage errors are logged and recorded in the
  manifest. Callbacks and local filesystem calls must return before the next
  phase starts; they are never abandoned to overlap cleanup. A callback that
  ignores cancellation can delay finalization indefinitely. Late completion
  records a step failure or an incomplete archive even if it returns nil.
  The archive budget includes preparation, collection and snapshot writes;
  the final manifest rewrite after termination is outside that budget.
- The pre-termination archive holds a manifest and the reports of `diagnostics.Collect` and
  `diagnostics.CollectCrashMetadata`, configured through `Config.Diagnostics`
  and `Config.CrashMetadata`, plus verification and capture reports. With a
  target registered through `CollectKernelClient`, it also holds
  `diagnostics.CollectKernelClients` of the targets, bounded by
  `Config.KernelClients`. Terminate those fixtures, and before them their
  consumers, through `Cleanup` so that the archive sees them; a fixture
  terminated by a later `t.Cleanup` is already gone and reported unavailable. A
  verification with `ArchiveLogs` adds every line of its window that its log
  check read, where the diagnostics keep only a log tail. The
  finalization of a passing run collects nothing. By default it goes into the
  test's `ArtifactDir`, which `go test` keeps only with `-artifacts`.
- A verification that is unexpected or incomplete fails the test. It never
  changes the cluster, and clean is evidence for the reported sources and
  window only.
- When the test binary has a `-timeout`, a `before-deadline` archive is armed
  `ArchiveTimeout` plus ten seconds before that deadline, because Go's
  timeout panic runs no cleanup; see
  [the failure archive](ceph-operations.md#the-failure-archive)
  for when it is taken and what its manifest holds.
- Adding a step after finalization has started fails the test. Nothing runs
  after another forced process exit (`os.Exit`, a signal, a cancelled job) or
  a lost runner.

## Related guides

The
archive layout, the manifest and the verification model are in
[Ceph operations](ceph-operations.md#failure-archive-and-post-test-verification);
contexts in cleanup code in
[Contexts and cleanup](contexts-and-cleanup.md); standalone
collection in [diagnostics](ceph-diagnostics.md).
