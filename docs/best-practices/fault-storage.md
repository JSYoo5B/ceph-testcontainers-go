# Device faults, full ratios and scrub repair

Use the [shared setup and helpers](fault-and-condition-reproduction.md) for these examples.

## Slow or fail an OSD's device

`fault/blockio` owns a disposable OSD main device: a sparse backing file, a
loop device and a device-mapper mapping held by a privileged keeper container
from an explicitly built helper image. `Apply` installs a bounded delay or an
EIO table; `Restore` puts the linear table back.

```go
// The helper image is built locally from the blockio extension source.
backend, err := blockio.Run(ctx, os.Getenv("CEPH_TEST_BLOCKIO_HELPER_IMAGE"),
	blockio.WithConfig(blockio.Config{Size: 1 << 30}))
if backend != nil {
	// Registered first, so it runs after the cluster's cleanup.
	t.Cleanup(func() {
		if err := backend.Terminate(context.Background()); err != nil {
			t.Errorf("release block device: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithPoolDefaults(1, 1)),
	ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
osd, err := backend.AttachOSD(ctx, cluster)
if err != nil {
	t.Fatal(err)
}
if err := backend.Apply(ctx, blockio.Profile{Delay: 250 * time.Millisecond}); err != nil {
	t.Fatal(err)
}
// ... the SUT's operations served by the OSD are slow.
if err := backend.Restore(ctx); err != nil {
	t.Fatal(err)
}
_ = osd
```

- Choose exactly one positive whole-millisecond `Delay` (at most
  `blockio.MaxDelay`) or `EIO: true`. A successful `Apply` confirms the
  installed table, not that a client experienced it.
- An EIO table can abort the OSD, and clients may see bounded timeouts rather
  than an EIO response. `Restore` does not restart an OSD that exited: start
  it separately, wait for clean state and verify old and new data with the
  client under test.
- The Docker host must already expose loop and device-mapper controls and
  register the targets; the fixture loads no kernel module. Missing host
  facilities are `ceph.ErrEnvironmentUnavailable`.
- Start the backend before the cluster and terminate the cluster before the
  backend. Keep a non-nil backend returned with an error and retry its
  cleanup.

## Fill the cluster with low full ratios

```go
change, err := override.SetFullRatios(ctx, cluster, ceph.FullRatios{
	NearFull: 0.0001, BackfillFull: 0.0002, Full: 0.0003,
})
// change is never nil: restore it also after a partial apply.
defer change.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
if err := waitForHealthCheck(ctx, cluster, "OSD_FULL"); err != nil {
	t.Fatal(err)
}
// Ordinary RADOS writes now wait. A librados write with the FULL_TRY
// operation flag fails with ENOSPC (errno 28) instead; reads still work.
if err := change.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

The cluster needs a little existing data for the OSDs to cross the thresholds,
and success verifies the map, not the OSD reports, so wait for the health
check. Ratios are stored as float32: compare against `observer.FullRatios`, not
your float64 literals. To test only `OSD_NEARFULL` or `OSD_BACKFILLFULL`, lower
only those ratios (for example `NearFull: 0.0001, BackfillFull: 0.90, Full: 0.95`);
ordinary writes still succeed in those states. Setting `FULL_TRY` is the
client's job; the module adds no client SDK.

Test a full cluster with lowered ratios rather than by filling a device: an
unpaced burst into a small OSD can make BlueStore's allocator abort the OSD
before the next report raises `OSD_FULL`.

## Reproduce a scrub inconsistency and repair it

`fault.InjectObjectDataError` makes one replica of one object unreadable for
scrub and recovery through Ceph's `injectdataerr`. No disk is touched and no
OSD stops.

```go
// The "app" pool of the common fixture: replicated, one PG, two replicas, and
// the object "victim" exists.
var mapping struct {
	PGID          ceph.PGID `json:"pgid"`
	Acting        []int     `json:"acting"`
	ActingPrimary int       `json:"acting_primary"`
}
out, err := cluster.Ceph(ctx, "osd", "map", "app", "victim", "--format", "json")
if err != nil {
	t.Fatal(err)
}
if err := json.Unmarshal(out, &mapping); err != nil {
	t.Fatal(err)
}
if len(mapping.Acting) != 2 || !slices.Contains(mapping.Acting, mapping.ActingPrimary) {
	t.Fatalf("expected a primary and a secondary: %+v", mapping)
}
replica := mapping.Acting[0]
if replica == mapping.ActingPrimary {
	replica = mapping.Acting[1]
}
if err := fault.InjectObjectDataError(ctx, cluster, "app", "victim", replica); err != nil {
	t.Fatal(err)
}
if err := cluster.DeepScrubPG(ctx, mapping.PGID); err != nil {
	t.Fatal(err)
}
objects, err := observer.PGInconsistencies(ctx, mapping.PGID)
if err != nil {
	t.Fatal(err)
}
if !slices.ContainsFunc(objects, func(o ceph.InconsistentObject) bool {
	return o.Namespace == "" && o.Name == "victim" && slices.Contains(o.UnionShardErrors, "read_error")
}) {
	t.Fatalf("deep scrub did not report a read error for victim: %+v", objects)
}
if err := waitForHealthCheck(ctx, cluster, "PG_DAMAGED"); err != nil {
	t.Fatal(err)
}
if err := cluster.RepairPG(ctx, mapping.PGID); err != nil {
	t.Fatal(err)
}
```

After the repair the health checks clear, and a new `DeepScrubPG` reports no
inconsistency.

- Inject into a replica, not the primary: an error on the primary leaves
  client reads working and the next deep scrub reports nothing.
- The pool must be replicated and use BlueStore OSDs.
- The injection lives in OSD memory until repair or an OSD restart. There is
  no handle, and `Terminate` does not undo it.
- With `noscrub` or `nodeep-scrub` held, `DeepScrubPG` and `RepairPG` wait
  until their deadline. `PGInconsistencies` reads the last deep scrub; it does
  not start one.
