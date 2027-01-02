# OSD block I/O faults

`fault/blockio` owns a sparse backing file, loop device, device-mapper mapping
and privileged keeper container. It accepts no existing disk, mapping or loop.
The backing file lives on the keeper's bounded tmpfs: written pages consume
Docker-host memory. This is a fixture for observing a client's behavior under
an OSD main-device fault, not a storage benchmark.

Start the backend before the cluster and terminate the cluster before the
backend. Register backend cleanup first so reverse-order cleanup preserves the
keeper while its OSD consumes the device. Keep a non-nil backend returned with
an error and retry its cleanup; do not remove its embedded container directly.
This fragment attaches an OSD, applies a delay, checks the live table and
restores it:

```go
backend, err := blockio.Run(ctx, blockio.HelperImage, blockio.WithConfig(blockio.Config{Size: 1 << 30}))
if backend != nil {
	t.Cleanup(func() { // runs after the cluster's cleanup
		if err := backend.Terminate(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
cluster, err := ceph.Run(ctx, image,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithPoolDefaults(1, 1)),
	ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
if _, err = backend.AttachOSD(ctx, cluster); err != nil {
	t.Fatal(err)
}
if err = backend.Apply(ctx, blockio.Profile{Delay: 250 * time.Millisecond}); err != nil {
	t.Fatal(err)
}
// Check backend.Status, run the service under test, then restore.
if err = backend.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

Choose exactly one positive whole-millisecond `Delay` (at most `MaxDelay`) or
`EIO: true`. A successful `Apply` confirms the installed table; it does not
prove a client experienced delay or an I/O error. `Status.Requested` is the
requested profile. `Identity` and `Tables` are separately observed native state;
A non-empty `PendingStep` names a step whose completion is not confirmed.
Do not replay `Apply`; the value says which call settles the step:

| `PendingStep` | Not confirmed | Settled by |
| --- | --- | --- |
| `create` | The creation of the mapping | `Status` or `Restore`, called again |
| `load`, `suspend`, `resume`, `clear` | One device-mapper step | `Status` confirms it. `Restore` confirms it and goes on to the linear table |
| `remove` | The removal of the mapping | `Terminate` |
| `release` | The mapping is gone; its file and loop device remain | `Terminate` |
| `keeper-release` | The keeper container remains | `Terminate` |

`Status.Live` names the profile of the live kernel table: the recorded linear
table, a delay with its observed duration, or EIO. It matches the whole table
against this backend's own device and full sector range, so the same target on
another device is unconfirmed. After a failed `Apply` it can differ from
`Requested`, which then names a profile that never became active. Check both
`Kind` and `Settled`:

```go
status, err := backend.Status(ctx)
if err != nil || !status.Live.Settled || status.Live.Kind != blockio.LiveDelay || status.Live.Delay != want {
	t.Fatalf("live profile: %+v, %v", status.Live, err)
}
```

`Settled` is false while the mapping is suspended, a table is staged, a step is
pending or someone else changed the table; `Reason` says which. After
`Restore`, a settled `LiveLinear` confirms the restored table. A released
backend has no live profile, so read it before `Terminate`.

`Restore` restores the recorded linear table. It does not restart an OSD that
exited, prove recovery or recover acknowledged bytes. An EIO fault can abort the
OSD; clients may observe bounded timeouts rather than an EIO response. Restart
the OSD separately, wait for clean state, and verify old and new data with the
client under test. A busy or unconfirmed consumer prevents `Terminate` from
releasing the mapping and keeper. Terminate the cluster, retry backend cleanup,
and use `Status.Released` to confirm release. The same order applies after an
`AttachOSD` that failed before its OSD had a container: the cluster's claim on
the device ends with `cluster.Terminate`, and until then the backend is retained.

`blockio.HelperImage` is the helper that ceph-testcontainers-images publishes
for contract 1 of its blockio extension, for linux/amd64 and linux/arm64.
`Run` never selects it by itself: pass it, or another image that meets the
contract, as `img`. A reference you pass, a digest reference included, is
used as given.

The helper image must contain Python 3, `sh`, `sleep`, `dmsetup`, `losetup` and
`blockdev`. The Docker host must already expose usable loop/device-mapper
controls and register the selected targets. The fixture does not install tools,
load host kernel modules or alter daemon configuration. Missing host facilities
are `ceph.ErrEnvironmentUnavailable`; missing image tools are an image capability
error. A registered `linear` target does not imply `delay` is registered.
[`ceph/preflight`](ceph-preflight.md) runs the same probe before
any fixture starts and reports Delay and EIO separately.

On a Docker Desktop VM without the `delay` target, load a `dm_delay` module
that you built for that VM with the explicit
[module setup](desktop-modules.md) before starting
fixtures. Loading is engine-wide and, on a kernel without module unloading,
removing it requires a restart of the disposable VM after releasing owned
devices.

The keeper and its private tmpfs must stay alive while a chain is retained.
A forced helper removal, helper restart or test-process/engine loss is outside
the retryable cleanup path; ordinary Docker resource reaping is not a device-
mapper or loop cleanup guarantee. Preserve the original cleanup error and the
keeper identity rather than forcing removal of a retained backend.
