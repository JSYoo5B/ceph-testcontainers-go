# OSD availability, relocation and placement

These examples use the [common fixture and the helpers](fault-and-condition-reproduction.md#common-fixture) `restoreOnCleanup` and `waitForHealthCheck`.

## Keep an OSD down without data movement

Stop an OSD process while `noout` keeps it in, so the SUT sees degraded PGs
but no backfill starts. Peers see closed connections at once. An OSD that ends
normally reports itself down, so the MON does not wait for the heartbeat grace.
The grace applies to an OSD that falls silent: a paused one, or one whose network
is cut. The two-OSD fixture of these pages has only one peer to report such an OSD,
and the MON needs `mon_osd_min_down_reporters` (2).

```go
baseline, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err)
}
hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
// hold is never nil: after a refusal its Restore does nothing.
restoreOnCleanup(t, "noout", hold.Restore)
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
osd := osds[0]
timeout := 10 * time.Second
if err := osd.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
if err := waitForHealthCheck(ctx, cluster, "OSD_DOWN"); err != nil {
	t.Fatal(err)
}
// Degraded reads and writes; the MON does not mark the OSD out, so no data
// moves. HealthDetails also reports PG_DEGRADED and OSDMAP_FLAGS.
if err := osd.Start(ctx); err != nil {
	t.Fatal(err)
}
if err := hold.Restore(ctx); err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
// WaitForClean compares OSD counts; the baseline pins the native UUIDs, so a
// replacement registered under the same ID does not pass.
states, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err)
}
result, err := expect.OSDs{Select: baseline, Up: true, In: true, Exact: true}.Evaluate(states)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result)
}
```

`Start` does not wait for the OSD to be up and in; `WaitForClean` waits for
the owned OSD counts and for every PG to be `active+clean`. To move data off a
running OSD instead, call `SetIn(ctx, false)` on its handle, wait with
`observer.WaitForPGClean` (`WaitForClean` cannot pass while an owned OSD is
out), and mark it in again.

## Freeze an OSD so clients hit their own timeouts

`fault.Pause` freezes every process of a container as `docker pause` does.
Sockets stay open, so peers see silence instead of a closed connection.
Holding `nodown` keeps the frozen OSD up, so clients keep sending to it.

```go
hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoDown, true)
restoreOnCleanup(t, "nodown", hold.Restore)
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
pause, err := fault.Pause(ctx, cluster, osds[1])
if pause != nil {
	restoreOnCleanup(t, "paused OSD", pause.Resume) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
// ... the SUT writes to "app" with rados_osd_op_timeout set in its client.
// Its operations fail with ETIMEDOUT (errno 110), and a primary that waits for
// the frozen replica reports SLOW_OPS after osd_op_complaint_time (30 s).
// A frozen primary reports nothing itself: pick the role of the frozen OSD
// with "ceph osd map" or Pool.OverridePGPrimary.
if err := waitForHealthCheck(ctx, cluster, "SLOW_OPS"); err != nil {
	t.Fatal(err)
}
if err := pause.Resume(ctx); err != nil {
	t.Fatal(err)
}
```

- Without `nodown`, peers report the frozen OSD down after the heartbeat
  grace (20 s). The MON needs `mon_osd_min_down_reporters` (2) reporters, so in
  a two-OSD cluster set it to 1 in section `mon` with `override.SetConfig`.
- The control container and an already paused container are refused.
  `Resume` is idempotent and retryable, and `Terminate` resumes what is still
  paused.
- A paused MDS stops sending beacons and the MON fails over to a standby; see
  [Make a daemon drop or delay messages](fault-network.md#make-a-daemon-drop-or-delay-messages)
  for an MDS that stays active while it ignores clients.

## Slow an OSD without silencing it

`fault.ApplyCPULimit` lowers the CPU bandwidth of a running daemon or client
container without restarting it. The process keeps its identity, memory and
connections; it answers late instead of not at all.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
limit, err := fault.ApplyCPULimit(ctx, cluster, osds[0], fault.CPULimit{NanoCPUs: 250_000_000})
if limit != nil {
	restoreOnCleanup(t, "CPU limit", limit.Restore) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
before, err := limit.Status(ctx)
if err != nil {
	t.Fatal(err)
}
// ... run the SUT against the slow OSD ...
after, err := limit.Status(ctx)
if err != nil {
	t.Fatal(err)
}
if after.ThrottledPeriods <= before.ThrottledPeriods {
	t.Fatal("the OSD was not throttled during the workload")
}
if err := limit.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

A slow reply alone does not show that the limit caused it; rising throttling
counters from `cpu.stat` do. The call needs cgroup v2 with the cpu controller
enabled for the container and `cat` in its image; an engine without that is
refused with `ceph.ErrEnvironmentUnavailable` before anything changes.
`Restore` puts the previous setting back and refuses a paused or restarted
container, so restore before stopping or pausing the target.

## Hold a pool relocation mid-flight

Create the state in which PGs have moved to new OSDs but objects are still being
recovered, and test client I/O against it.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(
		ceph.OSDConfig{DeviceClass: "fast"},
		ceph.OSDConfig{DeviceClass: "slow"},
	)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
app, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "app", Application: "rados", Replicas: 1, DeviceClass: "fast",
})
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
// ... write objects with the client
for _, flag := range []ceph.OSDFlag{ceph.OSDFlagNoBackfill, ceph.OSDFlagNoRecover} {
	hold, err := override.SetOSDFlag(ctx, cluster, flag, true)
	restoreOnCleanup(t, string(flag), hold.Restore)
	if err != nil {
		t.Fatal(err)
	}
}
if err := app.SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "slow"}); err != nil {
	t.Fatal(err)
}
// Pool.PGs now reports up/acting on the slow OSD with the PGs degraded in
// recovery_wait, or in recovering once they hold a recovery reservation. The
// flags stop the recovery either way. Up to Quincy 17.2.5 every PG can hold
// one, so check that Stats.ObjectsDegraded stays, not for a wait state.
// Reads of old objects trigger on-demand recovery and succeed; new writes
// succeed.
// Restore both flags, then poll Pool.PGs until every PG is active+clean on the
// slow OSD (WaitForClean alone can pass before the new mapping is reported).
```

`nobackfill` alone does not stop log-based recovery of small PGs, so hold
both flags. `SetPlacement` never deletes a rule: moving the pool back with
`app.SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "fast"})` reuses its
original rule.

## Aim a fault at the OSD that serves a PG

`Pool.OverridePGPrimary` makes a chosen OSD of a PG's acting set its acting
primary through a `pg-upmap-primary` entry. Replica placement is unchanged;
only the order of the acting set changes. A test can then stop or freeze the
OSD that really serves the SUT's objects.

```go
pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "served", Application: "rados", PGNum: 1, Replicas: 2,
})
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
snapshot, err := pool.PGs(ctx)
if err != nil {
	t.Fatal(err)
}
pg := snapshot.PGs[0]
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
var target *ceph.OSDContainer
for _, osd := range osds {
	if osd.ID != pg.ActingPrimary && slices.Contains(pg.Acting, osd.ID) {
		target = osd
	}
}
if target == nil {
	t.Fatalf("no secondary in the acting set: %+v", pg)
}
primary, err := pool.OverridePGPrimary(ctx, ceph.PGPrimary{
	PG: pg.PGID, OSD: target, RaiseMinCompatClient: true,
})
if primary != nil {
	restoreOnCleanup(t, "PG primary", primary.Restore)
}
if err != nil {
	t.Fatal(err)
}
// target now serves the PG. Stop or pause it: once it is down, a survivor
// serves the PG.
```

The call returns once the OSD map, `pg query` and `Pool.PGs` agree on the new
primary. `RaiseMinCompatClient` lets it raise `require_min_compat_client` when
the cluster is below what `pg-upmap-primary` needs; `Restore` lowers it again.
It does not prove that the SUT's client already holds the new map (an older
map is redirected by the OSDs), and CRUSH, weight or balancer changes can move
the primary again.
