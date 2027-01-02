# OSD startup calibration

Small functional fixtures can explicitly skip mClock's automatic capacity
benchmark without switching schedulers:

```go
const image = "quay.io/ceph/ceph:v20.2.6"
storage := ceph.OSDStorage{}.
	WithBlockSize(256 << 20).
	WithStartupBenchmark(ceph.OSDBenchmarkSkip)
cluster, err := ceph.Run(ctx, image, ceph.WithOSDStorage(storage))
if cluster != nil {
	testcontainers.CleanupContainer(t, cluster)
}
if err != nil {
	t.Fatal(err)
}
```

The ordinary fixture keeps native calibration policy. Use
`OSDBenchmarkNative` when explicitly selecting Ceph's native decision, or omit
the field to retain normal configuration precedence. Native is not a force
switch: a non-default configured capacity can avoid another calibration, and
MemStore or a different scheduler does not enter this mClock path. A benchmark
that rejects its measured capacity can leave compiled defaults in effect and
run again on a later restart.

## Quincy file size checks

`WithBlockSize` rejects sizes below 64 MiB. On Quincy 17.2.0 to 17.2.8 the fixture
sets `bluestore_rocksdb_options_annex = write_buffer_size=16777216` for
every file-backed BlueStore OSD. This reduces the native 256 MiB buffer
to 16 MiB for formatting, startup and offline tools. The reported version
selects the behavior independently of the registry and tag. A physical
block device and MemStore do not use this setting.

On upstream 17.2.8 with this annex, native mClock calibration exhausted
a 426 MiB file and completed at 427 MiB, twice at each size. The probe
used whole MiB. For an explicit `OSDBenchmarkNative` and explicit size,
`Run` and `AddOSD` return `ErrUnsupported` before registration at or below
426 MiB on 17.2.8 only. Earlier patches have no measured guard.
The check does not predict the result for an overridden OSD image
or caller tuning. An omitted policy leaves calibration to Ceph. Allow
extra space for workload data even when startup succeeds.

Set `bluestore_rocksdb_options` or `bluestore_rocksdb_options_annex` in
`WithConfigFile` to take control. The fixture preserves those values and
copies only the applicable RocksDB settings to the offline tool, where
`CEPH_CONF` names that file so that `ceph-bluestore-tool` reads it. Larger
buffers can exhaust a small file even when calibration is skipped.

## Resource and scheduling semantics

In the source of Squid 19.2.5 and Tentacle 20.2.4, the automatic workload prefills one
hundred 4 MiB objects, then performs 12,288,000 bytes of 4 KiB random writes and
cleans up. Prefill, cache flush and cleanup are additional to the timed write
phase. The 400 MiB prefill is object payload, not an exact prediction of block
allocation, resident memory or elapsed time. Later
patches were not checked.

A sparse file's logical size does not reserve physical space. Writes can
materialize backing blocks, and object deletion need not immediately release
those blocks or tmpfs pages. Capacity calibration on shared file-backed or tmpfs
storage measures that environment, rather than an isolated physical drive.
Skipping it can reduce fixture I/O and allocation without a reliable fixed
wall-time saving on every backend.

`OSDBenchmarkSkip` sets only `osd_mclock_skip_benchmark=true`. It leaves the
selected queue, force flag, HDD/SSD IOPS capacities and sequential-bandwidth
assumptions unchanged. mClock remains available with the capacities from normal
configuration; those numbers are QoS assumptions, not newly measured storage
performance. Select native calibration for capacity/QoS or backing-device
experiments where calibration is part of the intended behavior.

| Storage | Automatic mClock calibration |
| --- | --- |
| Container-local sparse BlueStore | Applies under native mClock conditions; explicit Skip bypasses it |
| `WithInMemory` BlueStore on a Docker tmpfs volume | Also applies; this is not MemStore |
| `WithVolume` BlueStore or an attached block device | Explicit policy follows the owned OSD's startup; use Native when studying that backing store |
| `WithObjectStore(OSDMemStore)` | Already excluded by native Ceph; explicit Native/Skip has no calibration effect |

The tmpfs ceiling is cluster-wide filesystem allocation, not reserved RAM or an
OSD RSS limit. Include replicas, metadata, recovery and any native calibration
when sizing it. RAM/RSS samples and allocated-file/volume usage are separate
observables; neither is an exact physical-I/O or peak-memory measurement.

## Lifecycle and precedence

The policy is a copied value in the OSD storage group, passed through its
existing `WithOSDStorage` option. It reaches initial OSDs, later `AddOSD`, the
same container's `Stop`/`Start`, and a retained store's `DetachedOSD.Reopen`.
The immutable launch recipe captures the selection. Restart does not reset the
store or claim that an earlier calibration will be cached.

An explicit Native/Skip becomes a command-line false/true value on the owned
OSD before its initialization. It takes precedence over `WithConfigFile` and
the MON configuration database. A later `override.SetConfig` cannot change a
pinned command-line policy. Omission adds no benchmark flag, so existing local
files and central overrides continue to work. Repeated selection in one
`OSDStorage` replaces its earlier value; conflicting carriers and invalid values
are refused before resource allocation.

The startup script checks that the binary understands the exact selected
option/value before preparing a store. An image that refuses it makes the
start fail with `ceph.ErrUnsupported` and the OSD as `Target`. This local input check does not prove a
live daemon ran or skipped calibration. Use the running OSD's admin socket and
calibration logs for that evidence. A non-nil partial cluster returned with an
error remains owned and must be terminated.

`osd_mclock_force_run_benchmark_on_init=false` alone does not bypass the first
normal calibration. Skip takes precedence over force. Changing capacity to an
arbitrary non-default value is not a substitute for a skip policy. Reducing
`osd_bench_duration` can reject the fixed automatic workload in its admissibility
precheck rather than make it proportionately shorter. Switching to `wpq`
changes scheduler semantics and is not this policy.

The repository's own tests and their qualification of these policies are
described in
[OSD startup policy tests](../contributing/testing.md#osd-startup-policy-tests).
