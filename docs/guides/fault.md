# Injecting faults

Import `github.com/JSYoo5B/ceph-testcontainers-go/fault` alongside `ceph` to
put a running cluster into a failure condition that a test wants to observe
its SUT under: a frozen daemon, a cut or slowed network path, a damaged
replica. Faults reproduce conditions for integration tests; they are not a
chaos platform or a performance tool. See
[API purpose and purpose tags](api-purpose.md).

The package has no fixture lifetime of its own: cluster-bound faults that return
a handle use the cluster created by `ceph.Run` and are restored by its
`Terminate`. `InjectObjectDataError` is one-shot: it returns no handle and
`Terminate` does not undo it.

The [`fault/blockio`](fault-blockio.md) package prepares disposable
block storage before attaching an OSD. Its keeper has its own lifetime: cluster
teardown restores the registered fault, and the caller releases the backend
after the cluster.

## Order of use

1. **Start a cluster** with `ceph.Run` (and any service fixture the SUT needs).
2. **Inject the fault** that the scenario needs:
   - `fault.Pause`: freeze every process of a daemon or client container.
   - `fault.PauseSite`, `fault.CrashSite` and `fault.ApplySiteLinkProfile`:
     [freeze or kill resident daemons or shape replication traffic](regional-zones.md#replication-and-site-faults).
     These operations also work without zones.
   - `fault.ApplyCPULimit`: lower the CPU bandwidth of a running daemon or
     client container, so it answers late instead of not at all.
   - `fault.ApplyIOLimit`: lower read/write IOPS or bandwidth of a running
     owned BlueStore OSD.
   - `fault.ApplyMemoryLimit`: lower `memory.high` for reclaim/throttling or
     `memory.max` for a hard ceiling on a running cluster container.
   - `fault.ApplyClockOffset`: move the wall clock of one MON process by
     whole seconds, for a MON started armed with `ceph.ClockConfig` (opt-in
     clock helper, `fault.ClockHelperImage`).
   - `fault.InterruptNetwork`: disconnect one endpoint from the public or
     cluster bridge.
   - `fault.ApplyNetworkProfile`: delay, drop, rate-limit, reorder, duplicate
     or corrupt the packets a container sends, optionally only to selected
     peers (opt-in netem helper, `fault.NetemHelperImage`).
   - `fault.ApplyZoneProfile`: the same profile at the boundary of a cluster
     with zones (`ceph.WithZoneConfig`), on what leaves one zone.
   - `fault.IsolateZone`, `fault.PauseZone` and `fault.CrashZone` cut a
     [regional zone](regional-zones.md) off or freeze or kill its daemons.
   - `fault.InjectObjectDataError`: make one replica of an object return a
     read error to scrub and recovery.
   - `fault.InterruptLink` / `fault.ApplyLinkProfile`: the same on a bridge the
     test owns, outside the cluster's planes.
3. **Run the SUT** under the fault.
4. **Observe** the effect with the cluster's observation APIs
   (`ceph.Observer`, `Pool.PGs`, `NetworkProfileLease.Status`,
   `CPULimitLease.Status`, `IOLimitLease.Status`, `MemoryLimitLease.Status`,
   `ClockOffsetLease.Status`, ...). A restored
   `NetworkProfileLease` or `ClockOffsetLease` has nothing left to measure,
   and its `Status` is refused with `ceph.ErrInvalidRequest`. Bracket a
   workload with `NetworkProfileLease.Counters` to
   [count its traffic](fault-injection.md#counting-the-traffic-of-an-interval).
5. **Restore** with the handle's `Resume` / `Restore` when the scenario needs
   recovery; `Terminate` restores what is still held. Keep a non-nil handle
   returned with an error unless it matches `fault.ErrPreviousFault`. In that
   case the earlier caller still owns cleanup.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
slow, err := fault.ApplyNetworkProfile(ctx, cluster, osds[0], fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        netip.MustParseAddr(clientAddress),
	Delay:       200 * time.Millisecond,
})
if slow != nil {
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := slow.Restore(cleanupCtx); err != nil {
			t.Errorf("restore network profile: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
// osd.0's replies to this client are delayed by 200 ms; nothing else is.
```

## Concepts and limits

- Ownership: cluster-bound handles are restored by `Terminate` (shaping first,
  then block I/O faults, endpoints, paused containers, clock offsets and
  finally CPU, I/O and memory limits). Faults that accept caller-owned
  containers must be restored before those containers are removed. I/O
  limits require an owned OSD; memory limits require an owned cluster container.
  Standalone link faults are the caller's: restore them before removing the
  bridge.
- Whole endpoint versus selected paths: `InterruptNetwork` cuts a whole
  endpoint; to cut selected paths use `ApplyNetworkProfile` with
  `Peer`/`Peers` and a `Loss` of 100 (`Peer` and `PeerPort` are the one-peer
  form of `Peers`). `Direction` picks what the target sends
  (`Outbound`, the default), what the peers send to it (`Inbound`, applied at
  each peer container's endpoint) or both, and `Phase: ConnectionSetup` only
  TCP connection setup, so existing sessions keep working while new
  connections fail.
- Zone boundary: `ApplyZoneProfile` shapes what one zone's router forwards,
  so one profile per zone covers each direction once; it refuses to shape
  while a container on the bridge belongs to no zone. See
  [Regional zones](regional-zones.md).
- Opt-in helpers: network profiles need an image that meets
  [netem contract 1](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/EXTENSIONS.md)
  (`fault.NetemHelperImage` is the published one) and an engine that grants it
  `NET_ADMIN`. The preflight refuses an unsuitable image, a missing capability
  or a kernel without the needed netem options before the target changes.
  [`ceph/preflight`](ceph-preflight.md) runs the same preflight
  before the cluster starts.
- Host networking: `InterruptNetwork` and network profiles refuse host-network
  clusters; `Pause` and `ApplyCPULimit` work there.
- CPU limits need cgroup v2 with the cpu controller enabled for the target and
  a cgroup namespace of its own (Docker's default), and `cat` in its image:
  the evidence is the kernel's `cpu.max` and `cpu.stat`, read inside the
  target. Engines without that, such as cgroup v1 hosts or rootless engines
  without CPU delegation, are refused before anything changes;
  [`ceph/preflight`](ceph-preflight.md) observes the same before the
  cluster starts. `Restore` puts
  back the baseline in its own encoding; an unset quota comes back as Docker's
  unlimited value -1. See
  [Limiting a container's CPU](fault-injection.md#limiting-a-containers-cpu).
- Clock offsets need a MON that was armed when its container was created
  (`ceph.ClockConfig.WithMonitors`, or `DaemonOptions.WithClockInstrumentation`
  for `AddMonitor`): only the long-running `ceph-mon` preloads the clock
  helper's libfaketime interposer, and every other process in the container
  keeps the real clock. The interposer covers the public `clock_gettime`
  route only, never `CLOCK_MONOTONIC`, the libc `syscall()` function, the
  vDSO symbol or a raw system call, and the host clock never changes. See
  [Offsetting a MON's wall clock](fault-injection.md#offsetting-a-mons-wall-clock).
- Ceph reacts to faults on its own schedule: a frozen or cut OSD is marked down
  only after its peers report it (heartbeat grace), and TCP hides reorder,
  duplicate and corrupt faults from Ceph. Hold `nodown` with
  `override.SetOSDFlag` to keep a frozen OSD up.
- Policy and admission changes (full ratios, OSD flags, the session blocklist)
  live in [`override`](override.md), even when a test uses them to
  provoke failures.

## Multiple clusters

Use [replication and site faults](regional-zones.md#replication-and-site-faults)
to group clusters explicitly. A site link selects traffic, while a site
pause or crash selects resident daemons across all zones.

## Limiting OSD throughput

`ApplyIOLimit` applies independent read/write IOPS or bandwidth limits to a
running owned BlueStore OSD. It uses cgroup v2 `io.max`, with a privileged
helper outside the OSD's cgroup, and needs no loop device, device-mapper
table or storage preparation. A lease preserves the selected keys' exact
finite/unlimited baseline, refuses foreign changes and restores during
fixture teardown. See [I/O limits](fault-injection.md#limiting-an-osds-io).


Worked
scenarios, client-side effects and the engines they were checked on are in
[Fault injection](fault-injection.md); error categories in
[Errors](errors.md).

### Live memory pressure and hard ceilings

`ApplyMemoryLimit(ctx, cluster, target, MemoryLimit{HighBytes: 16 << 20})`
installs cgroup v2 `memory.high` on an owned running cluster container.
`MaxBytes` selects `memory.max` independently; zero leaves a control alone.
Each selected limit must be positive, a multiple of the engine kernel's page
size (usually 4096) and lower than the baseline.
A high limit causes reclaim/throttling, while a hard ceiling can invoke
cgroup OOM. Neither promises a particular delay or death time. Compare
`Status().Kernel.Events` around a bounded workload; exit 137 alone is not
OOM evidence. After the daemon stops, `Status` retains Docker's `OOMKilled`
and exit outcome with a nil live `Kernel` reading. `LastKernel` is explicitly
historical. Docker can miss the OOM of a container that stops at once; compare
`LastKernel.Events["oom_kill"]` with an earlier reading when `OOMKilled` is false.

The privileged root helper runs outside the target cgroup, with host PID and
cgroup namespaces, using the target image's Python 3 and sleep. It has no
network or Docker socket. It changes only selected runtime memory controls;
Docker configuration, ancestors, swap and protection settings stay intact.
The target must belong to the cluster. `ceph/preflight.CapabilityMemoryLimit`
at helper level checks the same write/read/restore path on a disposable
helper, without claiming a workload effect.

Retain every non-nil lease, including one returned with an error, and call
`Restore`. It restores exact finite or unlimited baselines and removes its
helper; cluster teardown also restores it. Cleanup is retryable after a lost
reply or cancellation and refuses foreign selected values or a restarted
generation. Restore before restarting the target. A stopped generation loses
its runtime cgroup settings; Restore neither restarts it nor reverses lost
data. The test controls explicit daemon restart and SUT recovery.

The native path is qualified on Linux amd64 with Docker 29.9.1 and on macOS
arm64 with Docker Desktop 4.101.0 (247714), Engine 29.10.1 and kernel
7.0.14-linuxkit, using Ceph 20.2.4 essential/client role images and bridge
networking. The Desktop run used the observed virtualization process and a
privileged root helper with Seccomp 0 and host namespace access; the GUI's
backend/ECI selection was not independently read. Restricted configurations,
other Desktop backends, Windows and other Ceph releases remain unqualified.
Use preflight on the actual engine and retain native scenario evidence for
any additional supported configuration. A Desktop setting or kernel policy
change is never part of ordinary fixture startup.
