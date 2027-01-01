# Fault injection

This guide maps the conditions a Ceph client has to survive (slow daemons,
failovers, fenced sessions, full clusters, damaged replicas) to the APIs that
create them in a disposable cluster, and lists the traps of each. For the steps to apply them, see [`fault`](fault.md),
[`override`](override.md) and [`ceph`](cluster.md).

Every technique works with the official Ceph image and needs no privileged
container, with the following exceptions. Packet shaping below Ceph is an opt-in
extension whose separate helper image alone gets `NET_ADMIN` (see
[Delaying packets below Ceph](#delaying-packets-below-ceph)); the boundary of
a cluster with zones uses the same helper image for its routers and route
agents (see [A routed boundary between logical zones](#a-routed-boundary-between-logical-zones)).
Block I/O faults run a privileged keeper container from their own helper
image, such as `blockio.HelperImage` (see [Delaying or failing an OSD's device](#delaying-or-failing-an-osds-device)).
I/O throughput limits use a privileged helper from the OSD image, with host
PID and cgroup namespaces (see [I/O limits](#limiting-an-osds-io)).
Memory limits use the same privileges with the target container's image
(see [Memory limits](#limiting-a-containers-memory)).
Clock offsets copy a file out of the clock helper, such as
`fault.ClockHelperImage`, and never run it (see [Offsetting a MON's wall clock](#offsetting-a-mons-wall-clock)).

| Condition you want | API | What peers observe | Host network | Undo |
| --- | --- | --- | --- | --- |
| A daemon process exits | `Stop`/`Start` on a daemon handle | Closed connections right away | Yes | `Start` |
| A daemon or client is alive but silent | `fault.Pause` | No replies, no closed connection; down only after heartbeat grace | Yes | `PauseLease.Resume` |
| A daemon or client is alive but slow | `fault.ApplyCPULimit` | Replies and heartbeats arrive late; the process, its memory and its connections stay | Yes | `CPULimitLease.Restore` |
| An OSD has limited IOPS or bandwidth | `fault.ApplyIOLimit` | Writes or reads wait for the device budget; no fixed latency is promised | Not tested | `IOLimitLease.Restore` |
| A daemon is under reclaim pressure or a hard memory ceiling | `fault.ApplyMemoryLimit` | Throttling or cgroup OOM under a workload; no fixed delay or death time | Not tested | `MemoryLimitLease.Restore`, then explicit restart if needed |
| A MON's wall clock is wrong | `fault.ApplyClockOffset` on a MON armed with `ceph.ClockConfig` (opt-in clock helper) | `MON_CLOCK_SKEW` after the next timecheck round; the process and its quorum stay | Yes | `ClockOffsetLease.Restore` |
| A container loses one Docker network | `fault.InterruptNetwork` | The endpoint disappears | No | `NetworkInterruption.Restore` |
| Packets a container sends are delayed, dropped, rate-limited, reordered, duplicated or corrupted | `fault.ApplyNetworkProfile` (opt-in netem helper) | Slow or lossy replies from that container; connections stay up | No | `NetworkProfileLease.Restore` |
| Packets between the logical zones of one cluster are delayed, rate-limited or cut | `fault.ApplyZoneProfile` on a cluster started with `ceph.WithZoneConfig` | Slow or lost cross-zone replies; paths within a zone keep working | No | `NetworkProfileLease.Restore` |
| Replication between two clusters stops | `rbdmirror.Daemon.InterruptPeerLink`, `cephfsmirror.Daemon.InterruptPeerLink`, `multisite.Fixture.InterruptZoneLink` | Local service works, the peer link is gone | No | `NetworkInterruption.Restore` |
| A daemon drops or delays messages from one kind of peer | `override.SetConfig` with `ms_blackhole_*` or `ms_inject_delay_*` | The daemon stays up and keeps talking to the MON | Yes | `ConfigHandle.Restore` |
| An OSD runs a client's write after the client gave up | `override.SetConfig` with `osd_debug_inject_dispatch_delay_*` | The call ends with ETIMEDOUT; the OSD runs the write later, or discards it if the client disconnected | Yes | `ConfigHandle.Restore` |
| One client session is fenced | `override.AddBlocklist` | The OSDs reject that session | Yes | `BlocklistHandle.Restore` |
| Failed OSDs stay up or in across the cluster | `override.SetOSDFlag` (`nodown`, `noout`, ...) | Global map flags hold the OSD state | Yes | `OSDFlagHandle.Restore` |
| One stopped OSD stays in | `override.SetIndividualOSDNoOut` (`noout`) | Suppresses automatic out marking for that OSD | Yes | `OSDFlagHandle.Restore` |
| The cluster reports nearfull, backfillfull or full | `override.SetFullRatios` | `OSD_NEARFULL`, `OSD_BACKFILLFULL`, `OSD_FULL` | Yes | `FullRatiosHandle.Restore` |
| One OSD or MON filesystem runs out of bytes | `WithFilesystemLimit`, then the daemon's `ExhaustFilesystem` | Native ENOSPC; daemon failure and recovery need separate observations | Yes | `FilesystemExhaustion.Release`, then explicit daemon recovery |
| A chosen OSD serves one PG, so a fault hits the serving target | `Pool.OverridePGPrimary`, then `OSDContainer.Stop` or `fault.Pause` of that OSD | The PG's acting primary is the chosen OSD; once that OSD is down, a survivor serves the PG | Yes | `PGPrimaryOverrideHandle.Restore` |
| An OSD's main device is slow or returns I/O errors | `fault/blockio`: `Container.AttachOSD`, then `Container.Apply` | Slow OSD operations; with EIO the OSD can abort and clients see timeouts | Not tested | `Container.Restore`, then restart the OSD |
| A replica is damaged | `fault.InjectObjectDataError`, `DeepScrubPG`, `RepairPG` | Scrub errors, `PG_DAMAGED` | Yes | `RepairPG` or OSD restart |
| An OSD leaves the cluster | `OSDContainer.Remove`, `OSDContainer.SetIn` | Data moves to the remaining OSDs | Yes | `AddOSD` creates a replacement after removal. `SetIn(ctx, true)` reverses a previous `SetIn(ctx, false)`. |
| A CephFS write or truncate past a size limit fails | `cephfs.Filesystem.OverrideMaxFileSize` | EFBIG for the larger operation; smaller files stay usable | Yes | `MaxFileSizeOverrideHandle.Restore` |
| A CephFS MDS answers but refuses metadata mutations | `cephfs.MDS.ForceReadOnly` | EROFS for writes; reads of existing data work | Yes | None: replace the process, then `MDSReadOnlyFault.WaitReplaced` |
| A CephFS client cannot open a new session | `session.OverrideRefusal` (`cephfs/session`) | The new mount fails with EPERM; open sessions keep working | Yes | `RefusalOverrideHandle.Restore` |
| A CephFS client that lacks a client feature is refused or evicted | `session.OverrideRequiredFeatures` (`cephfs/session`) | A new mount of a client that does not advertise the feature fails with EPERM; its open session is evicted and blocklisted; clients that advertise it are admitted | Yes | `RequiredFeaturesOverrideHandle.Restore` (policy only; an evicted session stays closed) |
| The MDS evicts a silent CephFS client quickly | `session.OverrideTimeouts` (`cephfs/session`) with `fault.Pause` | Eviction and blocklisting after 30 s or more | Yes | `TimeoutsOverrideHandle.Restore` |
| An RBD exclusive lock moves to another client | `rbd.ImageClients` with `fault.Pause` and `override.AddBlocklist` | Lock break and fencing | Yes | Resume, then restore the blocklist |

Each condition ends with the cluster, so the undo step is optional when the test
terminates the cluster afterwards. Handles returned together with an error
follow [Contexts, ownership and cleanup](contexts-and-cleanup.md). The snippets
use `cleanupCtx` for a context that outlives the test's own context.

Not supported at all: firewall rules, TCP resets, socket destruction, and any
packet fault on host networks. The receiving side is shaped with
`NetworkProfile.Direction` (`fault.Inbound`), and packets are recorded with
[`capture`](capture.md). Without the netem helper, the alternatives are `InterruptNetwork`,
a separate cluster network (`NetworkConfig.WithSeparateClusterNetwork` with
`ceph.ClusterNetworkPlane`) and the [messenger options](#dropping-or-delaying-messages).

## Choosing the OSD that serves an object

A fault on one OSD affects an object only when that OSD serves the object's PG.
`Pool.ObjectPlacement(ctx, namespace, object)` asks Ceph where the object maps; pass `""` for the default namespace.
It reports the PG, the up and acting sets and their primaries at the returned OSDMap epoch, so pick the acting primary or a replica from it before injecting the fault.
Ceph maps an object that was never written, so the mapping says nothing about stored data: check the bytes through the application client.
The map can change at any time, so read the placement again after a change to the pool or the cluster.
To make a chosen OSD of the acting set serve the PG, use `Pool.OverridePGPrimary` from the table above.

## Stopping and starting daemons

`Stop` and `Start` on a daemon handle end and restart the process; peers see
closed connections at once. The container, its Ceph identity and its data are
kept.

| Daemon | Handle | Traps |
| --- | --- | --- |
| MON | `cluster.Monitors(ctx)` | With one MON, the MON is also the control container, so every fixture call fails until it starts again. Use `ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3))` or more. |
| MGR | `cluster.Managers(ctx)` | Use `ceph.WithClusterConfig(ceph.ClusterConfig{}.WithManagerCount(2))` so a standby takes over; `ManagerStatus` reports the active one. |
| OSD | `cluster.OSDs(ctx)` | A down OSD is marked out after `mon_osd_down_out_interval` (600 s). Hold `noout` to avoid data movement. `Start` does not wait for up and in: wait with `WaitForClean` for the whole cluster, or poll `OSDStates` for that OSD ([what each wait proves](#what-the-waits-prove-about-an-osd)). |
| MDS | `fs.MDSs()` | Configure `StandbyMDS` so a standby takes the rank. `fs.WaitReady` also waits for standby capacity, so restart the stopped daemon first. |
| RGW | `rgw.Gateways(ctx, cluster)` | In bridge mode Docker can map a new port on restart: call `S3Endpoint` again. |
| RBD and CephFS mirror daemons | `mirror.Daemons()` | `rbdmirror.Daemon.Status` reports the leader election. |

## Freezing a container

`fault.Pause` freezes every process of a
container like `docker pause`. Sockets stay open, so peers see silence instead
of a closed connection.

```golang
hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoDown, true)
defer hold.Restore(cleanupCtx) // never nil
if err != nil {
	t.Fatal(err)
}
pause, err := fault.Pause(ctx, cluster, osds[1])
if pause != nil {
	defer pause.Resume(cleanupCtx) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
// Client operations hit rados_osd_op_timeout; HealthDetails reports SLOW_OPS.
```

The control container and an already paused container are refused, and a
second pause of the same container returns the existing handle with an error.
`Resume` is idempotent and retryable. `Terminate` resumes owned pauses after
it restores network faults and before it removes containers; resume a caller-owned client container yourself before terminating it.

What Ceph does with the frozen container:

- OSD with `nodown` held: it stays up, client operations fail with ETIMEDOUT
  (errno 110) after the client's `rados_osd_op_timeout`, and the surviving
  primary reports `SLOW_OPS` after `osd_op_complaint_time` (30 s; lower it with
  `override.SetConfig`, section `osd`). Set the client timeout yourself, for
  example `conf_set("rados_osd_op_timeout", "5")` or `--rados-osd-op-timeout 5`.
- OSD without `nodown`: peers report it down after the heartbeat grace (20 s).
  The MON needs `mon_osd_min_down_reporters` (2) reporters, so in a two-OSD
  cluster set it to 1 in section `mon`, or the OSD is marked down only after
  `mon_osd_report_timeout` (900 s). After `Resume` the OSD rejoins.
- MDS: beacons stop and the MON fails over to a standby. To keep the MDS
  active while it ignores clients, use
  [`ms_blackhole_client`](#an-mds-that-ignores-clients).
- Client attached with `WithClient`: the servers reclaim its resources on their
  own timers. A RADOS watch (see `Observer.ObjectWatchers`) expires after
  `osd_client_watch_timeout` (30 s), and until then another client's notify
  fails with ETIMEDOUT. For RBD locks and CephFS sessions see
  [Handing over an RBD exclusive lock](#handing-over-an-rbd-exclusive-lock) and
  [Evicting a silent CephFS client](#evicting-a-silent-cephfs-client).

## Limiting a container's CPU

`fault.ApplyCPULimit`
lowers the CFS bandwidth of a running daemon or `WithClient` container, as
`docker update --cpus` does, without restarting it. The process keeps its
identity, memory and connections; it only gets less CPU time, so it answers
late instead of not at all.

```golang
limit, err := fault.ApplyCPULimit(ctx, cluster, osd, fault.CPULimit{NanoCPUs: 250_000_000})
if limit != nil {
	defer limit.Restore(cleanupCtx) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
before, err := limit.Status(ctx)
// ... run the SUT against the slow OSD ...
after, err := limit.Status(ctx)
// after.ThrottledPeriods > before.ThrottledPeriods: the OSD was throttled.
```

`ApplyCPULimit` returns without error only when the engine's settings and the
kernel's `cpu.max` of the same container generation show the limit; a lost
update reply is settled by that evidence, never by sending the update again.
`Status` reads `cpu.max` and the `cpu.stat` counters (`nr_periods`,
`nr_throttled`, `throttled_usec`). A slow reply alone does not show that the
limit caused it; rising throttling counters do.

The limit keeps the encoding of the target's current setting, which is the
baseline that `Restore` puts back:

| Baseline | Limit installed as | Restored as |
| --- | --- | --- |
| `NanoCPUs` (`--cpus`) | `NanoCPUs` | The same `NanoCPUs` |
| `CPUQuota`, with or without `CPUPeriod` | `CPUQuota` over the same period | The same `CPUQuota` |
| None, or a negative `CPUQuota` | `CPUQuota` over the same period | `CPUQuota` -1 (or the negative value found); the kernel reads `max` again |

Docker ignores a setting of zero on update, so an unset quota comes back as
Docker's unlimited value -1 rather than 0. The container behaves the same,
also after a restart. `Restore` checks the engine's settings and the kernel's
`cpu.max` after the update, and the cluster's `Terminate` restores a held
limit after it resumes paused containers.

Refusals, all before any update is sent:

- The limit is not below the current limit or the engine's CPU count, or does
  not give a quota of at least 1 ms and a whole number of microseconds per
  period.
- The container is not running, is paused, or mixes `NanoCPUs` with a quota or
  period.
- The engine does not use cgroup v2 or has no CFS bandwidth control, the
  container does not run in a cgroup namespace of its own (Docker's default on
  cgroup v2), the cpu controller is not enabled for it (`cpu.max` or the
  throttling counters of `cpu.stat` are missing, as on a rootless engine
  without CPU delegation), or its `cpu.max` does not express its engine
  settings. These are `ceph.ErrEnvironmentUnavailable`.

To learn before the cluster starts whether the selected engine meets these
prerequisites, use [`ceph/preflight`](ceph-preflight.md) with
`CapabilityCPULimit`: it applies the engine rules above to the engine
information and reads the same files in a CPU-limited container.

The files are read with `cat` inside the target, so that read counts against
the limit and the image must provide `cat`. This also works on desktop
engines, whose cgroups live in a VM the test process cannot read.

Retry `Restore` after resuming a paused container or undoing outside changes
to its settings. A stopped container only gets its settings back. After a
restart under the limit, only removal or replacement of the container
completes the lease. Restore before stopping, restarting or pausing the target.

## Limiting a container's memory

`fault.ApplyMemoryLimit` sets `memory.high` (`MemoryLimit.HighBytes`) for
reclaim/throttling, `memory.max` (`MaxBytes`) for a hard ceiling, or both.
Zero leaves a control unchanged; selected values must be positive,
a multiple of the engine kernel's page size (usually 4096) and below the
current baseline. The target must be a running container owned by the
cluster. Limits cover every process in that container.

The helper uses the target image's Python 3 and sleep, runs privileged as
root with host PID and cgroup namespaces, and has no network or Docker
socket. It changes only the admitted cgroup v2 generation's selected runtime
controls; it does not change Docker configuration, ancestors, swap or
protection settings. `preflight.CapabilityMemoryLimit` checks the same
write/read/restore path on a disposable helper before the fixture starts.
An observed prerequisite does not establish a workload effect.

Compare `MemoryLimitLease.Status().Kernel.Events` around a bounded SUT
workload to attribute reclaim or OOM. A hard ceiling can kill a process;
`memory.high` alone is not an OOM request. After the target stops, `Kernel`
is nil and `Status` retains Docker's `OOMKilled` and exit outcome.
`LastKernel` is historical, and exit 137 alone never proves OOM. Docker can
miss the OOM of a container that stops at once and leave `OOMKilled` false.
A `LastKernel.Events["oom_kill"]` count above an earlier reading of the same
run then shows the kill.

A limit refused before its change was sent returns no lease and leaves no
helper. Keep a non-nil lease returned with an error and restore it with a fresh
context. `Restore` puts back exact finite or unlimited baselines and removes
the helper; it refuses foreign selected values or a restarted generation.
Restore before restarting the daemon. It does not restart the daemon or
recover lost data. Cluster teardown also restores outstanding leases.

When a helper command is not known to have ended, for example because its
supervisor was killed, `Status` returns `ceph.ErrInvalidRequest` until
`Restore`. `Restore` cancels the command or, when that is not possible,
removes the helper to end it, starts a new helper from the same image and
restores and reads back the controls there.
See [Live memory pressure and hard ceilings](fault.md#live-memory-pressure-and-hard-ceilings)
for the qualified engine configurations and their limits.

## Offsetting a MON's wall clock

`fault.ApplyClockOffset`
moves the wall clock of one running MON process by a whole number of
seconds, so that a test can watch the cluster and its SUT meet a MON whose
clock is wrong: `MON_CLOCK_SKEW`, the timecheck, and the timing of leases and
tickets. The process keeps running; the offset is restored in the same
process.

A MON can take an offset only when it was armed as its container was
created, because an interposer cannot be attached to a running process.
`ceph.ClockConfig` arms the initial MONs and names the clock helper, which is
never selected implicitly; `ceph.DaemonOptions.WithClockInstrumentation` arms
one MON that `AddMonitor` adds:

```golang
const image = "quay.io/ceph/ceph:v20.2.6"
clock := ceph.ClockConfig{}.WithHelperImage(fault.ClockHelperImage).WithMonitors("a", "b", "c")
cluster, err := ceph.Run(ctx, image,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)),
	ceph.WithClockConfig(clock))
// ...
monitors, err := cluster.Monitors(ctx)
skew, err := fault.ApplyClockOffset(ctx, cluster, monitors[1], fault.ClockOffset{Offset: 2 * time.Second})
if skew != nil {
	defer skew.Restore(cleanupCtx) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
// ... the SUT runs while mon.b's clock is two seconds ahead ...
status, err := skew.Status(ctx)
// status.State == fault.ClockOffsetApplied, status.MeasuredMin <= 2s <= status.MeasuredMax
```

`Run` pulls the helper, copies its libfaketime interposer and build manifest
out of it without starting it, and refuses it before any daemon starts
unless the manifest describes the libfaketime `default` build and its hash,
ELF class and machine match the interposer. A helper that carries the
`intercept-syscall` build is refused: that build hangs every process that
loads tcmalloc, as every Ceph daemon does. `ceph.FactsOf(cluster).ClockInterposer`
records the accepted source commit and tree, toolchain, architecture and
hash.

An armed MON container receives the interposer and a timestamp file at `+0`
that the cluster owns, copied in before the container starts. Its startup
script preloads them only into its final `exec` of `ceph-mon`, with
`FAKETIME_DONT_FAKE_MONOTONIC=1` and a cache duration of one second. The
container environment carries none of these variables, so `--mkfs`, the key
and map tools before the daemon and every command executed in the container
later run with the real clock. A cluster without `ClockConfig` copies nothing
and starts every MON unchanged.

The MON image's C library must be able to load the interposer.
`fault.ClockHelperImage` needs glibc 2.34, so clock offsets are not supported
on Quincy 17.2.0 to 17.2.7 or Reef 18.2.0 to 18.2.2, whose images have
an older one. The helper is unverified on Quincy 17.2.8. An armed MON checks
this before it starts its daemon: `Run`, `AddMonitor` or
`MonitorContainer.Replace` then fails with an error that matches
`ceph.ErrImageCapability` and names the missing glibc version. An unarmed MON
is not affected.

`ApplyClockOffset` first admits the daemon: its own environment preloads the
cluster's interposer with the owned file and an unfaked monotonic clock,
has no `FAKETIME`, the interposer is mapped, the file holds `+0`, and a
measurement contains zero. It then rewrites the file in place and returns
without error once a measurement after the cache window shows the offset in
the same process. A measurement runs an uninstrumented `python3` in the MON
container that reads the real clock before and after a `mon_status` request
on the daemon's admin socket, and takes the daemon's own time from the
audit line the daemon logs for that request, so `MeasuredMin` and
`MeasuredMax` bound the daemon's clock minus the real one. Ceph stamps its
log with a coarse clock, so the interval is about 10 ms wide.

Ceph measures clock skew against the leader only. An offset of a follower
raises `MON_CLOCK_SKEW` for that follower; an offset of the leader reads as
the opposite skew of every follower. The warning appears after the next
timecheck round, every `mon_timecheck_interval` (300 seconds by default), so
a test that waits for it sets a shorter interval at bootstrap with
`WithConfigFile`. On 20.2.4, 19.2.5 and 21.2.0, with
`mon_timecheck_interval = 30` and `mon_timecheck_skew_interval = 10`, an
offset of two seconds either way of a follower or of the leader raised the
warning within 25 seconds of `ApplyClockOffset` returning and cleared it
within 10 seconds of `Restore` returning, without an election.

`Restore` rewrites the file to `+0` and returns only after a measurement
after the cache window shows the same process back at the real clock. It is
retryable: a paused container is refused until it is resumed, a stopped
container gets the `+0` file back, which its daemon reads when it starts,
and a removed container needs nothing. The offset survives a restart of the
MON in the file, and `Status` reports such a process as `Replaced`. After
`Restore`, `Status` refuses with an error matching `ceph.ErrInvalidRequest`,
because no offset is left to measure. The cluster's `Terminate` restores a
held lease after it resumes paused containers and before it stops the
daemons.

What the interposer does not change:

- `CLOCK_MONOTONIC`, and with it Ceph's timers and `quorum_age`.
- A clock read through the libc `syscall()` function, the vDSO symbol or a
  raw system call: the `default` build reaches only the public
  `clock_gettime` and related libc calls.
- The host clock, NTP and every other process, including the other daemons
  and the commands executed in the MON container. Time namespaces, virtual
  machines and kernel clock faults are not used.

Only MONs accept the instrumentation; `AddManager` refuses
`WithClockInstrumentation`.

## Interrupting a network endpoint

`fault.InterruptNetwork` disconnects
one container from one cluster bridge without stopping it. `Restore`
reconnects the same IP addresses and aliases, so the address Ceph advertised
stays valid. Bridge mode only.

```golang
// The cluster runs with NetworkConfig{}.WithSeparateClusterNetwork().
// Cut only replication and heartbeat traffic of osd.0.
cut, err := fault.InterruptNetwork(ctx, cluster, osds[0], ceph.ClusterNetworkPlane)
if cut != nil {
	defer cut.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
```

Typical uses:

- `PublicNetworkPlane` on two MONs of a 5-MON cluster: the other three keep
  quorum, and the cut MONs rejoin after `Restore`.
- `PublicNetworkPlane` on a `WithClient` container: the client loses the whole
  cluster.
- `PublicNetworkPlane` on a `cephfs/kernelmount` or `rbd/krbd` fixture made
  with `Config.HelperNetwork`: that one kernel client loses the cluster while
  the engine's other kernel clients keep it. Without `HelperNetwork` the
  kernel client lives in the engine daemon's network namespace and the fault
  does not reach it; see
  [CephFS kernel mounts](cephfs-kernelmount.md#network-of-the-kernel-client)
  and [Kernel RBD mappings](rbd-krbd.md#network-of-the-kernel-client).
- `ClusterNetworkPlane` on an OSD: it keeps its public listener while
  replication and heartbeats fail. With three or more OSDs on separate hosts,
  the MON marks it down after `osd_heartbeat_grace` and the OSD exits with
  `rebind cluster_messenger failed`; call `Restore`, then `Start`. With two
  OSDs one reporter is not enough and it stays up. With a single bridge both
  planes select the same endpoint.

Traps:

- The control container is not refused, but every fixture command fails while
  it is disconnected.
- An interrupted MON cannot `Start` until `Restore` reattaches it.
- Restore a non-nil handle returned with an error: Docker may have
  disconnected the endpoint anyway.
- `Terminate` restores owned interruptions before removing networks. Restore a
  caller-owned container's endpoint before you terminate that container.
  `fault.InterruptLink` on a named bridge is always caller-owned.
- `Restore` reattaches the endpoint, and Docker publishes the container's
  ports again: a port mapped to a random host port can come back on another
  one. Resolve `PortEndpoint` or `MappedPort` again after `Restore`, as a
  gateway's `S3Endpoint` does on every call.

## Delaying packets below Ceph

`fault.ApplyNetworkProfile` applies
the kernel's netem qdisc to the packets one container sends on one cluster
bridge. Ceph does not know about it: sessions stay up and peers see answers
late, while the container's other bridge and other daemons are unaffected.

This is an opt-in extension. `NetworkProfile.HelperImage` must name a helper
image such as `fault.NetemHelperImage`, which
[ceph-testcontainers-images](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/EXTENSIONS.md)
publishes for `linux/amd64` and `linux/arm64`. The helper runs in the target's
network namespace with `NET_ADMIN`; the target keeps its own image and
capabilities. [`ceph/preflight`](ceph-preflight.md) runs the
operation's netem preflight before the cluster starts:
`CapabilityNetworkNetem` for any profile, and `CapabilityNetworkRate`,
`CapabilityNetworkPacketFaults` or `CapabilityNetworkPeers` for a profile
with a `Rate`, packet faults or selected peers.

```golang
delay, err := fault.ApplyNetworkProfile(ctx, cluster, osds[0], fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Delay:       200 * time.Millisecond,
	Jitter:      20 * time.Millisecond,
})
if delay != nil {
	defer delay.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
// Reads served by osd.0 now take at least 200 ms; reads served by osd.1 do not.
status, err := delay.Status(ctx)
if err != nil || !status.Applied {
	t.Fatalf("delay: %+v, %v", status, err)
}
```

Before changing the target, the call checks the helper image, `NET_ADMIN` and
the kernel's netem (and every requested netem option) in a separate helper
without a network. Missing support wraps `fault.ErrNetemImageUnsupported`
(`ceph.ErrImageCapability`), `fault.ErrNetemPermissionDenied` or
`fault.ErrNetemKernelUnsupported` (`ceph.ErrEnvironmentUnavailable`); there is
no fallback. The full table is in the
`fault` reference, and the
classification in [Classified errors](errors.md#image-capabilities-and-optional-extensions).
[Rootful and rootless Podman](remote-docker-and-podman.md#network-fault-injection) lack the bridge sandbox identity required for network faults.
Other rootless engines and Docker Desktop's Enhanced Container Isolation may
refuse `NET_ADMIN` or the namespace join.

What to expect:

- By default only egress of the target is shaped. A request and its answer
  cross the interface once each way, so the answer arrives at least `Delay`
  late. To shape the other direction too, set `Direction` (see
  [Direction and phase](#direction-and-phase)).
- `Jitter` can reorder packets of one connection, which TCP repairs at some
  cost.
- An interface whose root qdisc is not the kernel's default is refused, and an
  endpoint holds one lease. List several peers in one lease instead.
- The lease ends with the interface. A target that stops, restarts or loses the
  bridge (also through `InterruptNetwork`) comes back unshaped and `Status`
  reports `Gone`.
- `Restore` removes only the lease's own qdisc. A replaced root, or a qdisc or
  filter someone added under it, is refused and the lease stays retryable.
- A canceled call can still have reached the kernel: restore every non-nil
  lease. `Terminate` restores owned leases first; restore a caller-owned
  container's lease before you remove the container.
- `Status` reports the kernel's installed state and netem's counters, not what
  the client measured.

### Counting the traffic of an interval

A positive counter can predate the workload, and a counter that was reset makes
an unsigned subtraction wrap. Take two samples with
`NetworkProfileLease.Counters` around the workload and subtract only what
`CheckComparable` allows:

```golang
before, err := lease.Counters(ctx)
// Run the client and check what it received.
after, err := lease.Counters(ctx)
if err := after.CheckComparable(before, fault.NetworkCounterBytes); err != nil {
	t.Fatal(err)
}
last, _ := after.Value(fault.NetworkCounterBytes)
first, _ := before.Value(fault.NetworkCounterBytes)
sent := last - first
```

- `Value` also reports whether the kernel's report had the counter. A missing
  counter is not a zero; an unchanged one is a valid difference of zero.
- Samples of different leases, in the wrong order, of a lost interface or a
  changed hierarchy, and a counter that decreased are refused with a
  `NetworkCounterMismatchError`. A replaced helper is not a reason: the qdisc
  and its counters survive it.
- A reset between the samples can go unnoticed when someone recreates the same
  hierarchy and the new counter passes the earlier value.
- With peers the counters are those of the selected packets of all peers.
  `Drops` counts both configured `Loss` and a full queue, for every peer.
- `NetworkCounterBacklog` and `NetworkCounterQueueLength` are momentary values
  and are never comparable.
- The test chooses the interval and the threshold. A difference does not show
  that a particular request was affected; check the client's or the receiver's
  own evidence.

### Selected peers

With `Peer`, only packets to that address are shaped, and with `PeerPort`
only TCP packets to that destination port. `Peers` lists up to
`fault.MaxNetworkPeers` `fault.NetworkPeer` entries of either family in one
lease. `Peer` and `PeerPort` are the one-peer form of `Peers`: they select
what `Peers` with the one entry `{Addr: Peer, Port: PeerPort}` selects and are
refused by the same rules; set one form or the other, not both. The installed priority map sends every other packet to an unshaped
band. `Status` reports `Applied: false` if that priority map changes or cannot
be confirmed. An in-place priority-map edit leaves the lease's root ownership
intact, so `Restore` can still remove the hierarchy if it contains only the
lease's qdiscs and filters.

```golang
// The MDS loses both OSDs; clients and the MON still reach it.
cut, err := fault.ApplyNetworkProfile(ctx, cluster, mds, fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peers:       []fault.NetworkPeer{{Addr: osd0}, {Addr: osd1}},
	Loss:        100,
})
```

`Loss: 100` without a `Delay` is a blackhole of one direction of one path.
Requests to the target still arrive, so a write may have run although its reply
was lost: read the outcome back with another client before treating the
operation as failed. Get peer addresses from a client's `ContainerIP` or from
`DaemonAddresses`. For an MDS path cut,
see [MDS sessions](messenger-client-fixtures.md#mds-sessions).

### Direction and phase

`Direction` picks which side of the selected paths is shaped:

| `Direction` | Shaped | Where the lease lives |
| --- | --- | --- |
| `fault.Outbound` (default) | What the target sends to the peers | The target's endpoint |
| `fault.Inbound` | What each peer sends to the target | Each peer's endpoint, one lease per peer container in `lease.PeerLeases` |
| `fault.BothDirections` | Both | The target's endpoint and each peer's |

The helper can only shape what an endpoint sends, so `Inbound` and
`BothDirections` put the same profile on each peer's own endpoint, selecting the
packets it sends to the target. Each peer address must therefore belong to a
running container on the same bridge, such as a daemon's address from
`DaemonAddresses`; any other address is refused before anything changes. A
`PeerPort` stays the peer's port in both directions: outbound it is the
destination port, inbound the source port of what the peer sends from it, so
one `NetworkPeer` selects both halves of a conversation with a daemon's
Messenger port. With `Inbound` alone nothing is applied to the target:
`lease.Status` is refused, so read each `lease.PeerLeases[i].Status`. `Restore`
and `Terminate` restore all of them.

`Phase: fault.ConnectionSetup` shapes only TCP segments with SYN set: the
target's connection attempts, and with `Inbound` the peer's handshake answers.
Established connections are untouched. With `Loss: 100` every session that
exists keeps working while every new connection on the path, a reconnect
included, never completes. It needs `Peer` or `Peers`.

```golang
// osd.0's msgr2 address: clients that are connected keep reading from it,
// a client that connects now times out on its objects.
setup, err := fault.ApplyNetworkProfile(ctx, cluster, client, fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        osd0,
	PeerPort:    osd0Port,
	Phase:       fault.ConnectionSetup,
	Loss:        100,
})

// The same OSD's answers to client, cut at the OSD's endpoint.
answers, err := fault.ApplyNetworkProfile(ctx, cluster, client, fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        osd0,
	PeerPort:    osd0Port,
	Direction:   fault.Inbound,
	Loss:        100,
})
```

Both selectors work below Ceph, on TCP. They cannot pick a Messenger frame or
message type: msgr2 frames are not at a fixed offset of a packet, and in secure
mode they are encrypted. To drop or delay messages by peer kind inside a
daemon, use `ms_blackhole_*` or `ms_inject_delay_*` (see
[Dropping or delaying messages](#dropping-or-delaying-messages)).
`TestNetworkDirectionAndPhase` shows both selectors against two OSDs.

### Bandwidth limits

`Rate` limits the selected packets to a `fault.NetworkRate`, from
`fault.MinNetworkRate` (64 Kbit/s) to `fault.MaxNetworkRate` (10 Gbit/s). It
composes with `Delay` and `Loss` in the same qdisc, and `Delay` may then be
zero.

```golang
fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        netip.MustParseAddr(clientAddress),
	Rate:        16 * fault.MegabitPerSecond,
}
```

- There is no burst allowance, and the rate counts Ethernet headers and whole
  segmentation offload packets, so application throughput stays a few percent
  below `Rate`. `Status` counters are not a throughput: time the workload.
- Waiting packets share one queue of `QueueLimit` packets (1000 by default).
  A full queue drops packets (`Drops`), and a large queue at a low rate adds
  latency to every selected packet, including Ceph heartbeats.
- Below about 1 Mbit/s one 64 KiB offload packet takes over half a second, so
  sessions with short timeouts may fail.
- A severe limit does not fail a transfer by itself: the connection stays up
  and data arrives slowly. The client fails only through its own timeout
  (`rados_osd_op_timeout`, which defaults to 0, no limit). A very small
  `QueueLimit` instead causes drops and retransmissions that make a transfer
  many times slower but still correct.

A limit on the path between a replicating daemon and the other cluster slows
replication without stopping it. Apply the lease on the source cluster to a
source OSD, with `Peer` set to the mirror daemon's address on the source
network (from the daemon's `Inspect` and the `NetworkName` field of `ceph.FactsOf(source)`).

Read progress from the mirror status, not from daemon readiness: during a
snapshot sync, the `rbdmirror.Container.ImageStatus` description carries
`replay_state` `syncing`, `syncing_percent` and `bytes_per_second`. rbd-mirror
writes its status only every 30 seconds, so poll over longer windows. After
`Restore`, compare the destination's bytes with its own client; the status
reports the snapshot in sync up to 30 seconds later.

### Packet faults

`Reorder`, `Duplicate` and `Corrupt` are `fault.NetworkPacketFault` values
with a `Percent` and an optional `Correlation`, added to the lease's netem
qdisc. `Reorder` needs a `Delay` and refuses `Jitter` and `Rate`; `Duplicate`
and `Corrupt` combine with every field.

```golang
fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        netip.MustParseAddr(clientAddress),
	Delay:       10 * time.Millisecond,
	Reorder:     fault.NetworkPacketFault{Percent: 25},
	Duplicate:   fault.NetworkPacketFault{Percent: 30, Correlation: 25},
}
```

The receiving kernel absorbs these faults before Ceph sees the bytes. It puts
reordered segments back in order, discards duplicates with a D-SACK, and drops
segments whose TCP checksum fails, which the sender retransmits. A Ceph
operation returning the right bytes therefore proves nothing about the fault,
and a moved counter does not mean an altered Messenger frame reached Ceph.

To observe the transport effect, read the receiver's own counters from
`/proc/net/netstat`, `/proc/net/snmp` and `/proc/net/snmp6` in its network
namespace before and after a bounded window:

| Fault | Receiver counter |
| --- | --- |
| `Reorder` | `TcpExtTCPOFOQueue` (and D-SACKs for segments retransmitted only because they were late) |
| `Duplicate` | `TcpExtTCPDSACKOldSent` |
| `Corrupt` | `TcpInCsumErrors`; on IPv6 also `Ip6InAddrErrors` for a flipped destination address |

Compare with an unselected receiver and with a window without the fault.
Receivers count a few reordered segments and D-SACKs without any fault, so
assert a margin, never zero or an exact count.

Traps:

- netem decides per queued packet, and a segmentation offload packet carries
  many segments, so a percentage is not a percentage of segments or bytes.
- `Corrupt` flips a bit in the packet's first buffer, mostly headers. A flipped
  IPv4 header does not reach the receiver's IP layer, and a flipped Ethernet
  address sends the packet elsewhere on the bridge.
- `Status` reports the installed faults and, for `Reorder`, netem's `Requeues`;
  neither shows what the receiver got.

## Interrupting links between clusters

The multicluster fixtures cut the path between two clusters while both keep
serving local clients.

| API | Endpoint removed | Kept |
| --- | --- | --- |
| `rbdmirror.Daemon.InterruptPeerLink` | The `rbd-mirror` daemon's endpoint on the source cluster's public bridge | Its destination endpoint, leader election, peer and image policies |
| `cephfsmirror.Daemon.InterruptPeerLink` | The `cephfs-mirror` daemon's endpoint on the destination cluster's public bridge | Source filesystem, MGR registration, directory and peer policies |
| `multisite.Fixture.InterruptZoneLink` | The gateway's endpoint on the multisite HTTP bridge | The local S3 endpoint, realm and period |

The handles have the `InterruptNetwork` contract, and each fixture restores
them in its own cleanup. Host-network fixtures are refused. A restored
endpoint does not mean the backlog is replicated: wait with `WaitReplayReady`,
`WaitSnapshotSynced` or `WaitSyncReady` and compare the data.

To cut one direction instead of a whole endpoint, use `ApplyNetworkProfile`
with a `Peer` and a `Direction`, or for RGW
`multisite.Fixture.ApplyZoneLinkProfile`,
which shapes only the packets one zone's gateway sends to another zone's
gateway. The peer zone then stops receiving changes while it still pulls its
own. For a cut of more than about 15 seconds, start the realm with a longer
[sync lease period](rgw-multisite.md#sync-lease-period).

## A routed boundary between logical zones

`ceph.WithZoneConfig` places a cluster's daemons and clients in logical
availability zones behind a routed boundary the fixture owns.
`Container.WithZone` places a caller's client container or a service daemon
in a zone, `Container.Zones` reports the zones, their routers and members, and
`fault.ApplyZoneProfile` delays, rate-limits or cuts what one zone's router
forwards on one plane. A `Loss` of 100 on every zone and plane partitions the
zones while paths within a zone keep working. Before it shapes anything,
`ApplyZoneProfile` checks the bridges of every configured plane, not only the
shaped one, for containers outside the zones. [Regional zones](regional-zones.md)
describes the topology, that check, the expected Ceph behaviour and the
limits; start there for a test of a service across zones. Whether the engine
starts the routers with their forwarding sysctls and grants the route agents
`NET_ADMIN` can be observed before the cluster starts with
[`ceph/preflight`](ceph-preflight.md) and
`CapabilityZoneBoundary`.

For a whole zone, `fault.IsolateZone` cuts both directions on all local
planes while the other zones can still communicate. `fault.PauseZone`
freezes the resident daemons and `fault.CrashZone` kills them. Each returns
one `ZoneLease`. Restore any non-nil lease even on error, as in the
[distributed example](regional-zones.md#distributed-control-daemons-and-whole-zone-faults).

The zones share each bridge's subnet. Docker 28 and later drop, in the
default `nat` gateway mode, a packet that reaches a bridge other than its
destination's, so a router between one bridge per zone would not carry
Ceph's addresses.

## Delaying or failing an OSD's device

[`fault/blockio`](fault-blockio.md) owns a disposable OSD main
device: a sparse backing file, a loop device and a device-mapper mapping
held by a privileged keeper container from an explicitly selected helper
image: `blockio.HelperImage`, the published one, or another image that meets
its contract.
`blockio.Run` starts the backend before the cluster, `Container.AttachOSD`
adds an OSD on that device to a cluster started without initial OSDs, and
`Container.Apply` installs a bounded delay or EIO table that
`Container.Restore` replaces with the linear one. The Docker host must
already expose loop and device-mapper controls and register the targets; the
fixture loads no kernel module. Restoring the table does not restart an OSD
that an EIO fault aborted. Follow the [block I/O cleanup sequence](fault-blockio.md). To learn before the cluster starts whether the selected engine has
these prerequisites, and to keep that answer with the test output, use
[`ceph/preflight`](ceph-preflight.md) with
`CapabilityBlockIODelay` or `CapabilityBlockIOEIO`.

## Dropping or delaying messages

Ceph's messenger fault options, set with `override.SetConfig`, make a daemon
drop or delay messages from one kind of peer. They need no privileges and work
on host networking.

```golang
// osd.1 drops client messages but stays up and keeps talking to its peers.
hold, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{
	Section: fmt.Sprintf("osd.%d", osds[1].ID),
	Name:    "ms_blackhole_client",
	Value:   "true",
})
defer hold.Restore(cleanupCtx)
if err != nil {
	t.Fatal(err)
}
```

```golang
// Every OSD delays each client message by a random 0 to 2 seconds.
for _, setting := range []ceph.ConfigSetting{
	{Section: "osd", Name: "ms_inject_delay_type", Value: "client"},
	{Section: "osd", Name: "ms_inject_delay_probability", Value: "1"},
	{Section: "osd", Name: "ms_inject_delay_max", Value: "2"},
} {
	hold, err := override.SetConfig(ctx, cluster, setting)
	defer hold.Restore(cleanupCtx)
	if err != nil {
		t.Fatal(err)
	}
}
```

| Option | Effect |
| --- | --- |
| `ms_blackhole_client`, `_osd`, `_mon`, `_mds`, `_mgr` | The daemon discards messages to and from that kind of peer. The connection stays open, so the peer notices only through its own timeout. |
| `ms_inject_delay_type` | Space-separated peer kinds whose messages are delayed, such as `client` or `osd`. |
| `ms_inject_delay_probability` | Probability of delaying each message; `1` delays all. |
| `ms_inject_delay_max` | Maximum delay in seconds, chosen uniformly from 0. |

`Section` selects all daemons of a kind (`osd`) or one daemon (`osd.1`). On one
OSD, only operations whose acting primary is that OSD are affected. Find the
primary before the test:

```golang
out, err := cluster.Ceph(ctx, "osd", "map", "volumes", "object-01", "--format", "json")
if err != nil {
	t.Fatal(err)
}
var mapping struct {
	PGID          ceph.PGID `json:"pgid"`
	Acting        []int     `json:"acting"`
	ActingPrimary int       `json:"acting_primary"`
}
if err := json.Unmarshal(out, &mapping); err != nil {
	t.Fatal(err)
}
```

### Delaying operations inside an OSD

`ms_blackhole_*` drops both directions, so in a client's own configuration
`ms_blackhole_osd` drops the request and the OSD never sees the write. To make
the OSD run a write after its client gave up, delay the operation inside the
OSD:

```golang
for _, setting := range []ceph.ConfigSetting{
	{Section: "osd.0", Name: "osd_debug_inject_dispatch_delay_duration", Value: "2"},
	{Section: "osd.0", Name: "osd_debug_inject_dispatch_delay_probability", Value: "1"},
} {
	hold, err := override.SetConfig(ctx, cluster, setting)
	defer hold.Restore(cleanupCtx)
	if err != nil {
		t.Fatal(err)
	}
}
// A client with rados_osd_op_timeout=2 gets ETIMEDOUT; osd.0 runs the write later.
```

The OSD sleeps for the duration at several points of each operation, so a
2-second duration delays a write by roughly 6 to 8 seconds. The sleeps also
slow OSD map handling: keep the duration short and restore it before reading
results.

An OSD map epoch published while the delay is held costs more than its own
sleeps. An operation stamped with the new epoch that reaches a PG still on the
old one waits for the map and goes through the queue again, about 4 seconds
more with a 2-second duration, which can exceed a client timeout sized for
the delay. Even an idle cluster publishes one such epoch: an OSD sends its
first beacon only once the host has been up for `osd_beacon_report_interval`
(300 seconds by default), and the MON records the beacon in a new epoch. On a
freshly booted CI host that point can fall inside the test. Call
`AdminSocket(ctx, "send_beacon")` on the `OSDContainer`, wait until
`osd_xinfo` in `ceph osd dump` has a `last_purged_snaps_scrub` time and
`ceph pg <pgid> query` reports that epoch, then set the delay.

The outcome depends on the client's connection when the OSD reaches the write:

- A client that timed out but stays connected: the OSD runs the write and its
  late reply is dropped.
- A client whose process was killed: once the OSD has seen the connection
  close, it discards the write (`osd_discard_disconnected_ops` is true by
  default).

The admin socket shows which happened. `dump_ops_in_flight` lists the held
operation; before it is decoded the description names the client and PG but
not the object, as in `osd_op(client.4266.0:1 2.0 2.fdab9b31 (undecoded) ...)`.
In `dump_historic_ops_by_duration`, an operation that ran has `started` and
`commit_sent` events, and a discarded one goes from `reached_pg` to `done`
without them. Read the object with another client as well; see
[Oracle recipe: write outcomes](native-commands.md#oracle-recipe-write-outcomes).

### An MDS that ignores clients

`ms_blackhole_client` on the active MDS makes it ignore clients while it keeps
sending beacons, so no failover happens. New libcephfs mounts fail with ETIMEDOUT.
After `client_mount_timeout`, session close can wait another 30 seconds for the silent MDS.
A five-second timeout took 36 seconds in CI.
Use `"mds." + status.Active[0].Name` from
`fs.MDSStatus` as the `Section`. Pausing the MDS container produces a failover
instead.

### Ordered runtime settings on one daemon

`override.SetConfig` stores an entry in the central configuration database
and verifies the stored entry. The entry survives daemon restarts; a
higher-priority local setting can still determine the effective value. A recipe that changes one daemon's running process instead,
in a fixed order and with each step's effective value journaled, composes
`override.SetDebugLevel` for the debug levels with the daemon's
`AdminSocket` for the settings that are not debug levels, such as
`ms_blackhole_client`, `osd_copyfrom_max_chunk` and
`osd_debug_inject_copyfrom_error`. The library has no primitive for those
settings: each has its own values and its own effect to prove, and the
composition below already keeps everything a primitive would.

For a blackhole fault, set `debug_ms` to `10/10` first so the first dropped message is visible, then enable `ms_blackhole_client`.
Restore the blackhole setting before the debug level.

For a copy fault, raise `osd_op_history_size` to 1000 as a journaled step before the baseline copy.
Cluster traffic can otherwise push the `copy-get` entries out of the default 20-operation history.
Copy an object smaller than the default chunk, then lower `osd_copyfrom_max_chunk` below the object size and repeat the copy.
Verify the smaller chunks and the copied bytes before enabling `osd_debug_inject_copyfrom_error`.
Restore the injector first, then the chunk size.
Repeat the copy and verify the bytes and original chunk size before restoring `osd_op_history_size` to its prior value.

Use `osd.AdminSocket(ctx, "config", "get", option)` for each non-debug read and `osd.AdminSocket(ctx, "config", "set", option, value)` for the write.
Stop before writing if either the container generation or the prior value is unavailable.

Each step of such a composition:

- reads the daemon's effective prior value and pins the container generation
  (`ID@StartedAt` from `State`) before its mutation, and journals the intent;
- records the step as applied only after the set succeeds and its readback
  matches the requested value. A failed set, failed readback or different
  value leaves the step uncertain and retains the prior value for restoration;
- restores in the reverse order, first comparing the generation (a restarted
  daemon lost the value: record it and set nothing), then observing the
  current value: the prior counts as restored, a third value is an outside
  edit that is left alone, and only the step's own value is set back, once,
  and read back;
- is not atomic with its neighbours, so a partial composition stays as it is
  until its evidence is recorded and its own restoration runs.

Command success is not evidence of the fault. Show the effect on the
selected operation, with a negative control before and the restored behavior
after: with `ms_blackhole_client` on an OSD a client write times out (110) and
the OSD logs `.handle_message blackhole osd_op(` at `debug_ms` 10; a lowered
`osd_copyfrom_max_chunk` shows as `copy-get max <chunk>` operations in
`dump_historic_ops` and a byte-identical copy; `osd_debug_inject_copyfrom_error`
fails `rados cp`.
The integration test in `osd_recovery_runtime_fault_composition_integration_test.go` verifies both sequences and checks that restoration leaves a restarted OSD alone.

Use `mds.AdminSocket(ctx, "status")` on the owned MDS. Pin its incarnation
with the returned `id` (GID), which changes when the daemon respawns.
Check it again before restoring an option so a new process keeps its own settings.

### Warnings

- Never set `ms_blackhole_client` on MONs (section `mon`, `mon.<name>` or
  `global`). The fixture's CLI is a client, so neither `SetConfig` nor
  `Restore` can reach the MON afterwards and nothing can undo it.
- Avoid it on MGRs: fixture commands served by the MGR (subvolumes, modules,
  PG statistics) stop.
- Do not set `ms_blackhole_*` in the `client` section, which the fixture's CLI
  reads. Put client-side options in your own client's configuration.
- Open a new client connection for each fault phase; the behaviour above holds
  for connections made after the change.
- Avoid `ms_inject_socket_failures`: its effect on short I/O is either total or
  invisible and varies between runs.

## Fencing a client session

`override.AddBlocklist` blocklists one
exact session, so the OSDs reject it.

```golang
fence, err := override.AddBlocklist(ctx, cluster, address, 10*time.Minute)
defer fence.Restore(cleanupCtx) // never nil
if err != nil {
	t.Fatal(err)
}
```

`address` is `IP:port/nonce` with a non-zero nonce, from the client itself
(librados `get_addrs`), `ObjectWatchers`, `rbd.ImageClients` or
`session.List` (`cephfs/session`). Bare IPs, ranges and existing entries are
refused. `Restore` removes only its own entry; whether the old session then
recovers is up to the client library, so most tests reconnect.

Before you attribute a rejection to a short fence, ask whether its original
entry is still the listed one. `Observer.BlocklistEntries` alone cannot tell,
because a listing taken later may already contain someone else's renewal.
`fence.Status` compares the exact address with the expiration that the MON
returned for the add:

| `State` | The listing has |
| --- | --- |
| `BlocklistEntryUnchanged` | the address with its original expiration |
| `BlocklistEntryAbsent` | no such entry; natural expiry and removal look the same |
| `BlocklistEntryChanged` | the address with another expiration; `Restore` refuses to remove it |

The MON keeps the expiration of an address that is already listed. A second
`osd blocklist add` therefore changes nothing; a renewal is a removal and a new
add. An error leaves the state unknown and is not evidence of absence. The status is
read from the MON's map: it does not show that an OSD has received the map. A
restored handle has no entry left to observe.

## Holding OSD map flags

`override.SetOSDFlag` sets or clears one
global flag (a `ceph.OSDFlag` constant) and restores its previous state.

```golang
flag, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
defer flag.Restore(cleanupCtx)
if err != nil {
	t.Fatal(err)
}
```

| Goal | Flags |
| --- | --- |
| A frozen OSD stays up so clients hit their own timeouts | `nodown` with `fault.Pause` |
| A stopped OSD stays in so no data moves | `noout` with `Stop` |
| Placement change or recovery stays incomplete | `nobackfill` and `norecover` together (`nobackfill` alone does not stop log-based recovery of small PGs) |
| No background scrub interferes | `noscrub`, `nodeep-scrub` (explicit `DeepScrubPG` requests still run) |

`noout` suppresses only automatic out marking. `OSDContainer.SetIn(ctx, false)`
still marks the OSD out. To protect one owned OSD, call
`override.SetIndividualOSDNoOut(ctx, cluster, osd.ID)`
and restore the returned handle after the test. Avoid changing that bit
with `cluster.Ceph` while the handle is active. For other per-OSD flags,
CRUSH-node flags and device-class flags, use `cluster.Ceph` and undo the
changes yourself.

## Making the cluster full

Use `OSDContainer.Capacity(ctx)` to inspect the latest `osd df` report for one owned OSD.
It covers all pools on that OSD. Use `Pool.Usage` for pool accounting and `Observer.FullRatios` for the policy thresholds.
A sparse BlueStore block file can reach its logical capacity while the backing filesystem still has space.
Check the filesystem independently when diagnosing host storage exhaustion.

Ceph reports whole KiB. The byte fields retain that granularity, and a nil counter means the report omitted it.
An out OSD or a reported total of zero makes `Capacity` return an error. Ceph can fill space fields with zeros before statistics arrive.
Check for a positive total before interpreting zero available bytes as a full device.
Wait for asynchronous reports before comparing samples from the same FSID, ID and UUID.
Allocation, replication and background work can change the counters by a different amount than the client wrote.

`override.SetFullRatios` lowers the
nearfull, backfillfull and full thresholds, so a cluster with little data
reports the full states without filling a device.

```golang
change, err := override.SetFullRatios(ctx, cluster, ceph.FullRatios{
	NearFull: .0001, BackfillFull: .0002, Full: .0003,
})
defer change.Restore(cleanupCtx) // never nil; restore also after a partial apply
if err != nil {
	t.Fatal(err)
}
// Poll HealthDetails until Checks contains OSD_FULL, then exercise the client.
```

- Ratios are stored as float32. Compare against `Observer.FullRatios`, not your
  float64 literals.
- Success verifies the map, not OSD reports: wait for the health check.
- On a full map librados makes ordinary writes wait. To get ENOSPC (errno 28)
  or EDQUOT, set the `FULL_TRY` operation flag in your client, not
  `FULL_FORCE`. A delete with `FULL_TRY` is admitted while the map is full.

### The ratios are a policy, not a capacity

The full ratio acts on the utilization that the OSD last reported. It does not
reserve space. With one small OSD (`OSDStorage.WithBlockSize`), the native
tests observed three different stops:

| Workload | What stops the writes | OSD |
| --- | --- | --- |
| Writes paced at about 1 MiB/s, default ratios | `OSD_FULL` and `POOL_FULL`; later writes wait | Keeps running; deleting objects clears `OSD_FULL` and writes resume |
| An unpaced burst, default ratios | BlueStore's allocator: `_do_alloc_write failed ... (28) No space left on device` | Aborts before the next report raises `OSD_FULL` |
| Any writes with the full ratio and `osd_failsafe_full_ratio` at 1 | The allocator, as above | Aborts |

An OSD that aborted this way often cannot start again in place: BlueFS cannot
get space at mount, and the daemon aborts, either in `BlueRocksEnv` or in
BlueFS itself with `bluefs enospc`. Both were observed on Tentacle 20.2.4.
The outcome depends on the free space that the first abort left, and a store
with enough of it mounts and serves its data. Do not use a failed restart as
the proof of exhaustion. Lengthening the block file does not add space in
either case. Run `ceph-bluestore-tool bluefs-bdev-expand` on the stopped store
before relying on the added capacity.

For a named-volume rehearsal, verify the allocator failure and daemon
exit before detaching. If a singleton has no peer to report its failure,
mark the stopped OSD down in the map first. Follow the
[offline growth sequence](offline-stores.md#extend-a-stopped-osd).
Use separate fixtures to compare growth alone with explicit expansion,
since starting a daemon consumes the detached handle.

So test a client's reaction to a full cluster with `SetFullRatios`, as above.
Do not fill a device and expect `OSD_FULL` first.

Two other storage layers stop differently:

- A separate BlueFS DB device (`bluestore_block_db_*` before the OSD is added)
  that fills up does not refuse writes. BlueFS moves metadata to the main
  device and raises `BLUEFS_SPILLOVER`.
- By default the MON store lives in the container's writable layer (with
  `MonitorStorage.WithVolume`, in its own volume), on the engine's
  disk, which the fixture never fills. `mon_data_avail_warn` and
  `mon_data_avail_crit` are percentages of that filesystem's available
  space. Setting one above the current share (`override.SetConfig`, section
  `mon`) raises `MON_DISK_LOW` or `MON_DISK_CRIT` without writing anything.

### Exhausting an isolated daemon filesystem

For a real filesystem ENOSPC condition, select
`OSDStorage.WithFilesystemLimit` or `MonitorStorage.WithFilesystemLimit`
before cluster startup, then call that daemon's `ExhaustFilesystem` with
positive byte and time budgets. Each daemon gets a separate bounded tmpfs
volume and keeper. This fills neither the engine disk nor a sibling daemon's
store, and it differs from the full-ratio policy and BlueStore allocator
exhaustion above.

Retain the returned `FilesystemExhaustion`, including on error. Only
`Status().Outcome == ceph.ExhaustionOutcomeByteCeiling` establishes a write that returned
ENOSPC with no available bytes and free inodes. Budget exhaustion, OOM,
inode exhaustion or an incomplete result does not establish that condition.
`Release` removes the owned filler after its writer has stopped; retry
uncertain cleanup with a fresh context. It does not restart a failed daemon
or restore quorum. Perform recovery explicitly and check the SUT's data.

These tmpfs ceilings reserve no RAM and may encounter memory pressure before
ENOSPC; budget total store and process memory against the engine. Ordinary
volume-backed offline tools/checkpoints, shared OSD in-memory storage and
MemStore cannot be combined with this backend.

The limit applies to each daemon, including later additions. It is independent
of the sparse BlueStore block size. The engine must support local tmpfs volumes
and the essential image must include Python 3. Each keeper runs without network
access. The backend needs no host mount, privileged container or module
loading. Rootless or managed engines may refuse local tmpfs volumes. The
filesystem limits do not bound daemon RSS or reserve physical memory. A
tmpfs can swap. Use ordinary volumes for retained replacement and offline tools. Losing a keeper or restarting the engine can lose data. The fixture
refuses further operations after the keeper generation changes.

Set a timeout of at most two minutes and a byte budget no greater than the
filesystem ceiling plus 64 KiB. Check the allocation result, descriptor closure
and block and inode counts before drawing conclusions. A second fill requires
release of the first. Release fences delayed writes and removes only the
identified filler after the writer gives up its lock. A failed status query
leaves the outcome unknown. Verify daemon identity as well as acknowledged
data after recovery. Cluster teardown removes the filesystems only after
confirming that their users are gone.
See FilesystemFill
and FilesystemExhaustion
for the request and cleanup contracts.

## Damaging a replica

`fault.InjectObjectDataError`
makes one replica of one object unreadable for scrub and recovery through
Ceph's `injectdataerr`. No disk is touched and no OSD stops.

```golang
// Use a clean two-replica pool. Read mapping with
// "ceph osd map scrub victim --format json" as above.
if len(mapping.Acting) != 2 || !slices.Contains(mapping.Acting, mapping.ActingPrimary) {
	t.Fatalf("expected a primary and a secondary for scrub/victim: %+v", mapping)
}
replica := mapping.Acting[0]
if replica == mapping.ActingPrimary {
	replica = mapping.Acting[1]
}
if replica < 0 || replica == mapping.ActingPrimary {
	t.Fatalf("missing secondary for scrub/victim: %+v", mapping)
}
if err := fault.InjectObjectDataError(ctx, cluster, "scrub", "victim", replica); err != nil {
	t.Fatal(err)
}
if err := cluster.DeepScrubPG(ctx, mapping.PGID); err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
objects, err := observer.PGInconsistencies(ctx, mapping.PGID)
if err != nil {
	t.Fatal(err)
}
if !slices.ContainsFunc(objects, func(o ceph.InconsistentObject) bool {
	return o.Namespace == "" && o.Name == "victim" && slices.Contains(o.UnionShardErrors, "read_error")
}) {
	t.Fatal("deep scrub did not report a read error for victim")
}
if err := cluster.RepairPG(ctx, mapping.PGID); err != nil {
	t.Fatal(err)
}
```

Traps:

- Inject into a replica, not the primary. An error on the primary leaves
  client reads working and the next deep scrub reports nothing.
- The pool must be replicated and use BlueStore OSDs. A pool with `PGNum: 1`
  keeps every object in one PG.
- The injection lives in OSD memory until repair or an OSD restart. Nothing
  undoes it at `Terminate`, and there is no handle.
- Without a PG primary, `DeepScrubPG` and `RepairPG` can wait until the
  startup timeout or your deadline. `RepairPG` fails when no authoritative
  copy exists.
- `PGInconsistencies` reads the last deep scrub; it does not start one.

## Removing an OSD or marking it out

`OSDContainer.Remove` drains, stops,
purges and removes an OSD. At least one other owned, container-backed OSD
with a matching native registration must remain outside removal or detach.
If the drain times out because the remaining OSDs cannot hold the data, add
capacity or adjust pool replication and retry `Remove`. Once a purge has been
issued, finish cleanup before calling `AddOSD`.

`OSDContainer.SetIn``(ctx, false)`
marks an OSD out while it keeps running. During that time wait with
`WaitForPGClean`; `WaitForClean` cannot pass while an owned OSD is out. For
an abrupt loss, `Stop` the OSD instead.

### What the waits prove about an OSD

Neither wait looks at an individual OSD:

| Wait | OSD condition | PG condition |
| --- | --- | --- |
| `WaitForClean` | The cluster status counts as many OSDs in total, up and in as the fixture owned at the start of the wait. These are three cluster-wide numbers; no OSD ID or UUID is read. | At least one PG, all exactly `active+clean`. |
| `WaitForPGClean` | None. | At least one PG, all exactly `active+clean`. |

Both also need an available MGR. Choose by what the test has to establish:

- **The cluster is whole again.** After `Start`, `AddOSD` or `SetIn(ctx, true)`,
  `WaitForClean` suffices when every owned OSD is meant to be up and in and
  the test does not depend on which OSD came back. While the cluster holds
  only the fixture's OSDs, equal counts mean that none of them is down or
  out. An OSD registered outside the fixture blocks the wait only while it
  makes one of the three numbers differ from the owned count. If an owned
  OSD's registration has disappeared and an outside OSD is up and in, the
  numbers match again and the wait passes; the UUID comparison below
  detects that case.
- **Recovery finished while an OSD stays out or down.** `WaitForClean` cannot
  pass, because the up or in count stays below the owned count. Use
  `WaitForPGClean`: it waits for the PGs alone and says nothing about the OSD
  topology, so it also passes when another OSD has dropped out and the PGs
  have recovered without it.
- **The OSD the test stopped is the one that returned.** Equal counts do not
  identify an OSD. Read
  `OSDStates`
  and compare the entry of that OSD. `expect.OSDs` selected from a baseline
  taken before the fault pins the native UUID, so an ID that a replacement
  re-registered does not pass:

  ```golang
  baseline, err := observer.OSDStates(ctx) // before the fault
  if err != nil {
  	t.Fatal(err)
  }
  // ... osd.Stop, the SUT runs, osd.Start ...
  if err := observer.WaitForClean(ctx); err != nil { // counts and PGs
  	t.Fatal(err)
  }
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

  To check the stopped OSD alone, select only its baseline entry and leave
  `Exact` unset. The evaluation is one observation and does not poll; see
  [OSD membership](ceph-expect.md#osd-membership) in the `expect`
  package.

## Making an MDS read-only

`cephfs.MDS.ForceReadOnly`
sends `force_readonly` to the current GID of an owned MDS that holds the only
active rank of its filesystem. The daemon keeps its rank and its sessions; a new client reads
existing files, and its writes and other metadata mutations fail with EROFS
(errno 30). The MON health reports `MDS_READ_ONLY` for that daemon.

- The state lives in the MDS process and has no inverse command. Only a new
  process ends it: `MDS.Stop` and `ceph mds fail <gid>` hand the rank to a
  standby, or `MDS.Stop` and `MDS.Start` restart the daemon under a new GID.
  `MDSReadOnlyFault.WaitReplaced` confirms that another GID holds the rank;
  it does not replace the process.
- The fault reproduces the result of a metadata-pool write error, not the
  error: no pool or OSD is touched, so a new process starts writable.
- A client that held write capabilities or buffered data before the fault is
  not covered. Use a new mount for each phase, also after the replacement.

## Evicting a silent CephFS client

The MDS evicts a silent client after `session_timeout` (60 s) or
`session_autoclose` (300 s). These are MDS map settings, so `override.SetConfig`
cannot change them;
`session.OverrideTimeouts`
shortens them for one filesystem, to no less than 30 s.

```golang
fs := cephfs.Filesystems(cluster)[0]
change, err := session.OverrideTimeouts(ctx, fs, session.Limits{
	Timeout:   30 * time.Second,
	Autoclose: time.Minute,
})
if change != nil {
	defer change.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
pause, err := fault.Pause(ctx, cluster, client)
if pause != nil {
	defer pause.Resume(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
// Poll session.List until the session is gone and BlocklistEntries until its
// Address appears.
```

- If no other client wants the frozen client's capabilities, its session stays
  `open` until `Autoclose`. If another client requests them, the MDS evicts it
  once `Timeout` passes, and the other client sees only data the frozen client
  had flushed.
- Eviction also blocklists the address. Ceph created that entry, so `Restore`
  does not remove it. It expires after `mon_osd_blocklist_default_expire` (one hour by default).
- After `Resume`, the old session fails with ESHUTDOWN (errno 108). A new mount
  gets a new nonce and works.
- `session.List` lists the client once per rank and includes the fixture's own
  short-lived probes. Match your client by `ID`, since on host networking every
  container shares the hostname.

## Handing over an RBD exclusive lock

`rbd.ImageClients` reads an image's
watchers and locks. With `fault.Pause` and `override.AddBlocklist` it
reproduces an unresponsive client that holds the exclusive lock.

```golang
status, err := rbd.ImageClients(ctx, cluster, "rbd", "", "disk")
if err != nil {
	t.Fatal(err)
}
owner := status.ExclusiveOwner() // nil when nobody holds the lock
pause, err := fault.Pause(ctx, cluster, ownerClient)
if pause != nil {
	defer pause.Resume(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
fence, err := override.AddBlocklist(ctx, cluster, owner.Address, 10*time.Minute)
defer fence.Restore(cleanupCtx)
if err != nil {
	t.Fatal(err)
}
// Another client now takes the lock almost immediately. Resume the old owner,
// wait until its write fails with errno 108, and only then call fence.Restore.
```

- Without fencing, another client's write waits until the frozen owner's watch
  expires (`osd_client_watch_timeout`, 30 s), then librbd breaks the lock and
  blocklists the old owner itself. That entry is not the fixture's and stays
  for an hour.
- Keep the fence until the old owner's write reports `ESHUTDOWN` (errno 108).
  With automatic locking, an unfenced writer can reacquire the lock.
  With manual locking, a writer without the lock can report `EROFS` even if it never saw the blocklist.
- Watchers and locks are two separate reads, so poll for a stable answer
  during a handover. The name is resolved once, to `ImageID`, and both
  lists are read from that ID's header object; a failed lock read returns
  the ID and the watchers with its error. `expect.ImageClients` in
  [`rbd/expect`](rbd-expect.md) evaluates one read against the
  expected owner, its watch and departed watchers, and names each difference.
- A kernel RBD client (`rbd/krbd`) needs no pause: fence its session,
  break its stale lock and unmap it before `fence.Restore`, as
  [Handing writes over to a replacement](rbd-krbd.md#handing-writes-over-to-a-replacement)
  describes.

## Observing the effect

| Check | Use it for |
| --- | --- |
| `HealthDetails` | `SLOW_OPS`, `OSD_DOWN`, `OSD_FULL`, `OSD_SCRUB_ERRORS`, `PG_DAMAGED`, `MDS_READ_ONLY` |
| `OSDStates`, `OSDFlags` | Up/in state and weight of owned OSDs, global flags |
| `Pool.PGs` | PG states, up/acting sets and primaries |
| `QuorumStatus`, `ManagerStatus` | MON quorum and the active MGR |
| `MonitorContainer.LocalStatus` | One MON's local view during an election or loss of quorum. Check peers and client outcomes before inferring an outage. |
| `cephfs.Filesystem.MDSStatus`, `session.List` | Rank ownership, standbys and client sessions |
| `BlocklistEntries`, `ObjectWatchers`, `rbd.ImageClients` | Fencing, watches and locks |

Health and placement reports lag behind the event that caused them, so poll
them under a deadline instead of asserting once.

## Related APIs

- [`ceph`](cluster.md): scrub helpers, `OSDContainer.Remove`, `OSDContainer.Release`, `OSDContainer.SetIn`, bounded filesystems and `ExhaustFilesystem`.
- [Contexts, ownership and cleanup](contexts-and-cleanup.md): handles returned with errors.
- [`fault`](fault.md): `Pause`, `ApplyCPULimit`, `ApplyIOLimit`, `ApplyMemoryLimit`, `InterruptNetwork`, `ApplyNetworkProfile`, `ApplyZoneProfile`, `InjectObjectDataError`.
- [`fault/blockio`](fault-blockio.md): delay and EIO faults on an owned OSD device.
- [Host network and native clients](host-network.md): which faults work in host mode.
- [`override`](override.md): `SetConfig`, `SetMessengerPolicy`, `AddBlocklist`, `SetFullRatios`, `SetOSDFlag`.
- [`rbd`](rbd.md), [`rbd/mirror`](rbd-mirror.md), [`cephfs`](cephfs.md), [`cephfs/mirror`](cephfs-mirror.md), [`rgw/multisite`](rgw-multisite.md).
- [Regional zones](regional-zones.md): `ceph.WithZoneConfig`, `Container.Zones`, `Container.WithZone`.
- [Running native commands](native-commands.md): anything without a typed API.

## Limiting an OSD's I/O

`fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{WriteBytesPerSecond: 1 << 20})`
constrains I/O attributed to an already-running OSD's cgroup and backing
block device. `ReadBytesPerSecond`, `WriteBytesPerSecond`, `ReadIOPS` and
`WriteIOPS` are independent positive limits; zero leaves that key alone.
A selected limit must be below an existing finite limit. This affects all
paths on that device in the container, not just the BlueStore file. It
permits bursts and is not the fixed-delay or EIO injection of `fault/blockio`.

Retain a non-nil lease even when Apply returns an error. `Restore` restores
only the selected keys to their exact finite or unlimited baseline, then
removes the helper. It refuses outside changes to those keys and a restarted
container, preserves unrelated keys, and is retryable after a partial write,
lost reply or failed helper removal. The cluster retains outstanding leases
for teardown; restore before stopping, restarting or detaching the OSD.
Restoration does not restart a daemon or undo application effects. Once
Restore removes the helper, that lease's `Status` is no longer available.
A helper command that is not known to have ended is settled as for
[memory limits](#limiting-a-containers-memory).

The operation needs a rootful Linux engine with cgroup v2 `io.max` and
permission to start a privileged root helper in the host PID and cgroup
namespaces. The helper runs the OSD's image with Python 3 and sleep, outside
the constrained cgroup, with no network or Docker socket. It changes only
the admitted target generation's selected device/keys; it never enables
controllers, moves processes, changes ancestor cgroups or configures the
host. No loop device, device-mapper target or pre-cluster setup is used.
It reuses the existing Ceph image's native-command supervisor and idle
entrypoint requirements; it introduces no separate helper image or tool
package. `ImageContractNativeCommand` checks the shared Python requirement.

Device resolution happens inside the Docker engine: a named volume's
filesystem device, an overlay upper directory's device, or a block-backed
store's device. A partition resolves to its parent disk for `io.max`.
MemStore, tmpfs, missing controllers, denied cgroup access and unresolvable
backing devices are refused. Probe/read failures are not evidence of missing
engine support. Rootless/delegated engines, remote filesystems and complex
stacked-device attribution have not been qualified.

`ceph/preflight.CapabilityIOLimit` uses the same helper configuration,
resolver and live apply/readback/restoration code on its disposable helper.
An observed prerequisite is not proof that a particular OSD workload reaches
that device. `Status` returns effective settings, device I/O counters and
raw cgroup I/O pressure. Compare counters around a bounded workload and
verify the SUT response and restoration. Asynchronous BlueStore AIO can be
throttled without increasing `io.pressure`; pressure is not a complete
oracle for it. The native scenario pairs a synchronous direct-I/O witness
in the same cgroup/device with a real pending client write, then restores
both and verifies the client's data.

Qualified configurations use Ceph 20.2.4 official essential/client role
images, bridge networking and named-volume sparse BlueStore files:

- Linux amd64, Docker 29.9.1, kernel 6.8.0-117-generic, ext4 on LVM.
- Debian 13 amd64 VM, Docker 26.1.5, kernel
  6.12.118+deb13-cloud-amd64, ext4 on a virtio disk. Both `loop` and
  `dm_mod` were absent and blocked from loading throughout the run.
- Docker Desktop 4.101.0 on macOS arm64, Engine 29.10.1, LinuxKit
  7.0.14-linuxkit, ext4 on the VM disk. The privileged helper has host PID
  and cgroup access; restrictive ECI or authorization policies, other
  Desktop versions/backends and Windows are unqualified.

These runs establish settings, real I/O blocking, client recovery and
cleanup. They do not establish a throughput benchmark or a fixed time at
which Ceph must report a slow operation. The Linux kernel
[cgroup I/O interface](https://docs.kernel.org/admin-guide/cgroup-v2.html#io)
describes the device-level limits and filesystem-dependent writeback
attribution.
