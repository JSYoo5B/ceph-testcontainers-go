# Checking prerequisites

Import `github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight` to check,
before a fixture starts, whether the Docker engine that the fixture would use
meets its prerequisites. The report is safe to share: keep it in the test
output, a CI artifact or an issue. It covers the engine itself and every
fixture feature whose success depends on the engine: the block I/O faults of
[`fault/blockio`](fault-blockio.md), the network profiles and
CPU, I/O and memory limits of [`fault`](fault.md), zone boundaries,
host networking, packet capture, the IPv6 address families, the RBD immutable
object cache and the engine kernel's RBD and CephFS clients. Preflight is something the test asks for: no fixture runs it,
and a fixture's own operation-time checks still decide.

For kernel modules that you build and supply, the explicit
[module setup](desktop-modules.md) `check` command
additionally checks your module files against the selected engine's kernel
and reports the loading prerequisites. That host tool never inserts a module
during `check`; loading is a separate setup action.

## Estimate memory and disk

The estimators compare a fixture with a memory and disk budget before it
starts. They work with the official split role images
(`ghcr.io/jsyoo5b/ceph-testcontainers-<role>:official-<release>`) of Squid
19.2.7 and 19.2.8 on Linux amd64, and of Tentacle 20.2.5 and 20.2.6 on Linux
amd64 and, for some fixtures, Docker Desktop linux/arm64. The measurements
ran on 19.2.7 and 20.2.5. The next patch of each line uses the same numbers,
and `MeasuredRelease` in the report names the patch they come from. Umbrella
21.2.2 has not been measured, and any other image or release returns
`Unsupported` with the release it found and the releases that work.

Run `go test ./ceph/preflight -run '^ExampleEstimateResources$' -v` from the
repository root. The [compiled example](../../ceph/preflight/sizing_example_test.go)
holds the workload and storage per cluster fixed while changing the number
resident on one engine. A negative margin is a shortfall.

```go
p := preflight.FixturePlan{
	Release: "20.2.6", Architecture: "amd64", ShortWorkload: true,
	Monitors: 1, Managers: 1, OSDs: 3, TotalPGs: 17,
	Store: ceph.OSDBlueStore, Benchmark: ceph.OSDBenchmarkSkip,
	BlockMiB: 768, SharedTmpfsMiB: 3072, CumulativeWriteMiB: new(48),
}
b := preflight.ResourceBudget{
	FreeMemoryMiB: new(int64(10000)), MemoryLimitMiB: new(int64(8192)),
	FreeDiskMiB: new(int64(4096)), DiskLimitMiB: new(int64(4096)),
	MissingImagesMiB: new(int64(0)),
}
for _, count := range []int{1, 2} {
	p.Clusters = count
	r := preflight.EstimateResources(p, b)
	if r.Unsupported != "" || r.Memory.MarginMiB == nil || r.Disk.MarginMiB == nil {
		fmt.Println(r.Unsupported, r.Memory.Unknown, r.Disk.Unknown)
		continue
	}
	fmt.Printf("clusters=%d: memory %+d MiB, disk %+d MiB\n", p.Clusters, *r.Memory.MarginMiB, *r.Disk.MarginMiB)
}
```

One cluster leaves 3392 MiB memory and 3456 MiB disk. Two fall short by
1344 MiB memory and leave 2816 MiB disk. Inspect `Memory.PartsMiB` and
`Disk.PartsMiB` for the contributions in MiB. One reaper serves the engine.
Each cluster gets its own toolkit, cache and kernel allowance, daemon costs,
storage helpers and writable layers. Shared tmpfs counts once per cluster.
Limited filesystems count once per daemon. Disk BlueStore uses each full
block size. MemStore adds twice the cumulative writes per OSD for heap
and once per OSD for shutdown disk. Count overwrites even after deletion.
The configured MemStore capacity cannot bound writes.

### Estimate the same options you launch

Decode a document with [config.Decode](cluster.md#fixture-configuration-files) if needed.
Combine it with Go options once. Pass the same image, option slice and
wrapper choice to the estimator and to startup. For example, with a
Tentacle official split image set containing essential and client:

```go
doc, err := config.Decode([]byte(`{"cephtestcontainers":"v1","Cluster":{"OSDCount":3,
  "OSDStorage":{"InMemory":3221225472,"BlockSize":805306368,"StartupBenchmark":"skip"},
  "RBD":{"Pools":[{"Name":"data","PGNum":16}]}}}`))
if err != nil {
	return err
}
opts := []testcontainers.ContainerCustomizer{
	ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)), doc,
}
input := preflight.StartupPlan{
	Package: "rbd", Architecture: "amd64", ShortWorkload: true,
}
report := preflight.EstimateStartup(input, b, "", opts...)
// Inspect report.Unsupported, both Unknown fields and margins first.
// If you choose to proceed, use rbd.Run(ctx, "", opts...).
```

The RBD selection replaces the wrapper default. The 16 requested PGs
plus one for `.mgr` give the 4800/640 MiB example above. An empty RBD
Pools list suppresses the default pool. An empty Filesystems or Gateways
list fails decoding.
Go's zero-argument `WithFilesystems` and `WithGateways` select their defaults.
Use `Package: "ceph"` for no wrapper defaults, `"cephfs"` for one filesystem,
or `"rgw"` for one gateway. Count normalized filesystem pools and the four
default gateway pools once. The latter assume ordinary user creation.

`EstimateStartup` uses Run's local option resolution, including file reads,
service replacement, duplicate checks and pool normalization. Keep files
and options unchanged through startup. Raw container customizers (including
bound callbacks), custom tuning, unmatched role tags and unmeasured network
layouts return a fixed explanation. Of the input values it repeats only the
release of official split images. It never
runs callbacks or connects to Docker. It cannot verify the actual image
behind a tag. Supply the engine architecture, resident copies, workload,
writes and budget yourself. Check the actual engine separately and retain
normal error handling and cleanup even with a positive margin.

### Use the selected engine

Call `sample, err := preflight.ObserveResources(ctx, essentialImage, "amd64", b)`
before any of the three estimators. Use `"arm64"` for Docker Desktop.
Handle the error before passing `sample` as the budget. The probe has a
two-minute deadline. Cancellation matches the context error. A failed pull
or missing `python3` matches `ceph.ErrImageCapability`.
The call can pull the helper image and starts and removes a temporary
container. It replaces both free values with Linux `MemAvailable` and space
available on the helper's root filesystem, rounded down to MiB. These are
point samples with competing use already reflected, including the probe.
The reaper allowance stays in demand even if a reaper is already running.
No client-host capacity or engine total substitutes for an unavailable sample.

Supply remaining headroom under effective limits, including VM, parent
cgroup and quota constraints. For an explicitly unconstrained resource
use `math.MaxInt64` as the limit. Use disk comparisons
only for a common backing filesystem. For separate stores, leave the
disk limit nil and compare the parts against each filesystem separately.
Subtract only outstanding reservations via `ReservedMemoryMiB` and
`ReservedDiskMiB`. Set `MissingImagesMiB` to the measured space for missing
layers plus unpack scratch once across all clusters, after helper startup.
Use zero for warm images. Leave unknown inputs nil. The corresponding
margin stays nil with an explanation in `Unknown`, even when demand is known.

### Measurement limits

Set `ShortWorkload` only for the combinations below. `EstimateResources`
and `EstimateStartup` use the same rows. Zero clusters means one. The
ceph, cephfs and rgw defaults fall outside these rows. Use the default
Messenger mode and policy. Sizes are MiB per OSD for blocks and per
cluster for shared tmpfs. Both volumes means MON and OSD volumes.
Separate tmpfs means 128 per MON and 1280 per OSD. All rows support
Linux amd64. The last column lists the Desktop subset.

| Clusters | MON/MGR/OSD | PGs | Store and backing | Block | Benchmark | Services | Desktop |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 1/1/2 | 9 | BlueStore local, both volumes or separate tmpfs | 1024 | native or skip | none | no |
| 1 | 1/1/2 | 9 | BlueStore shared 3072 | 1024 | native or skip | none | skip only |
| 1 | 1/1/3 | 9 | BlueStore shared 3072 | 1024 | native | none | yes |
| 1 | 1/1/2 | 9 | MemStore local | 128 | native or skip | none | no |
| 1 | 1/1/3 | 17 | MemStore local | 192 | skip | none | no |
| 1 or 2 | 1/1/3 | 17 | BlueStore shared 3072 | 768 | skip | none | one only |
| 1 | 1/2/3 | 17 | BlueStore both volumes | 768 | skip | none | no |
| 1 | 3/1/3 | 17 | BlueStore separate tmpfs | 768 | skip | none | no |
| 1 | 1/1/4 | 9 or 33 | BlueStore local | 1024 | skip | none | no |
| 1 | 3/2/3 | 65 | BlueStore local | 768 | skip | active and replay MDS, one RGW | no |
| 1 | 3/2/4 | 81 | BlueStore local | 1024 | skip | active, replay and standby MDS, one RGW | yes |

For plain Tentacle RBD with skipped calibration, the same options can
yield 1440 MiB for a short workload and 192 MiB resident with a 448 MiB
setup peak for idle RBD. Choose `EstimateStartup` for the former, including
cache, kernel and toolkit allowances. Choose `EstimateRBDResources` for
the idle joint measurements described below. The peak includes residency.

These used official split role images, default bridge, two replicas,
minimum size one, short administrative work and 4 MiB puts cycling four
keys (up to 48 MiB for 17 or 65 PGs, otherwise 32 MiB). Include
system and service PGs. Count active, replay and idle standby MDS separately.
Services were idle after bootstrap. Use `CumulativeWriteMiB` for MemStore.
The measurements ran on Linux amd64 with Squid 19.2.7 and Tentacle 20.2.5, with a
smaller Tentacle Docker Desktop linux/arm64 sample. Squid adds 256 MiB per
manager. See the [shared tmpfs example](desktop-setup.md) for the 4800 MiB
Tentacle plan.

Check `Unsupported` first. Unmeasured combinations have no demand estimate.
Do not extrapolate to sustained traffic, snapshots, recovery, custom tuning
or unbounded object counts and log growth. Check store room for startup,
replication and churn separately. Estimates give no guaranteed maximum,
CPU or deadline prediction. They neither modify nor gate fixture startup.

### Idle RBD clusters and regional replication

Use [ExampleEstimateRBDResources](../../ceph/preflight/regional_sizing_example_test.go)
for the narrower idle profile. Pass each set of options to `rbd.Run(ctx, "", opts...)`
with an explicit image set. For a pair start the source first, wait for clean,
repeat on the destination and use `mirror.Run` with the selected rbd-aux image,
the two containers and pool `rbd`. Wait for receiver readiness. Terminate
the mirror, destination and source in that order, including partial results.

Each cluster has one MON, one MGR and a replicated 8-PG RBD pool plus
one system PG. Use local 1 GiB BlueStore blocks, skipped calibration,
two replicas, minimum size one, IPv4 and one bridge plane. The control
has two OSDs. The regional source has one OSD with the MON and MGR in
the quorum zone and one in the other zone. The destination has a second
OSD in that other zone. Use the default MON and MGR placements and
`fault.NetemHelperImage`. Only the pair adds a default snapshot receiver on
the destination. Leave images unenrolled and services idle.

One router per zone attaches to every plane. Each routed member namespace
needs a route agent. A second plane adds bridge attachments and routes.
Setup clients and their agents can overlap daemon startup. The pair keeps
the first cluster running throughout setup and adds replication networking
and the receiver. These are joint samples. Common reaper memory (16 MiB)
and missing layers count once per engine. Other placements, planes,
services, releases, active replication and data I/O need separate
measurements. Keep `Idle` false when the mirror configuration or workload
does not match. The estimator cannot inspect a later `mirror.Run` call.

The example gives 252 MiB resident headroom under a 700 MiB memory budget
but a 132 MiB setup shortfall. Disk leaves 1500 MiB after 100 MiB of
image preparation. Check `Peak` as well as `Resident`. Neither is a guarantee.

#### Measurement record

Linux amd64, Docker 29.9.1, cgroup v2, warm official Tentacle 20.2.5
split essential/client and rbd-aux for replication. Sample summed Docker
scope `memory.current` every 250 ms on an otherwise empty engine, including
the reaper. Record maxima through readiness and for 12 seconds afterwards.
Values are resident / setup MiB, truncated to whole MiB for observations.
Separate fresh starts supplied the calibration and repeat columns.

| Shape | Calibration | Allowance | Repeat |
| --- | ---: | ---: | ---: |
| Plain | 174 / 416 | 192 / 448 | 174 / 434 |
| Regional | 177 / 419 | 208 / 480 | 178 / 446 |
| Pair | 411 / 764 | 448 / 832 | 412 / 750 |

The repeat had 18–36 MiB resident and 14–82 MiB setup headroom.
A third run estimated each decoded configuration before launch with
700 MiB of advisory headroom. Observations were 173 / 439, 178 / 446
and 413 / 747 MiB respectively. The observed pair exceeded that budget
by 47 MiB. Over both validation runs the allowances exceeded observed
resident peaks by 18–36 MiB and setup peaks by 9–85 MiB. These are sample
errors, not statistical bounds. Sampling
can miss short peaks and warm caches can shift charges between containers.
Disk reserves full blocks plus 128 MiB per monitor and 512 MiB per cluster
for layers and scratch (2688 or 6400 MiB). Sparse allocation at idle is
much smaller. In the third run, engine filesystem free-space losses
peaked at 59, 60 and 127 MiB (reservation minus observed loss of 2629,
2628 and 6273 MiB). After termination they were 0, 1 and 0 MiB. The
shared reaper remained until process exit. No cold pulls, forced OOM or storage exhaustion were tested.

## Image requirements

`ObserveImages` checks an explicitly selected operation contract against an
image reference. `Observe` checks the engine and the image prerequisites of
block I/O and fresh kernel RBD preparation. An image that cannot run an
engine probe leaves that engine check unknown.

```go
report, err := preflight.ObserveImages(ctx,
	preflight.ImageRequest{Image: blockio.HelperImage, Contract: preflight.ImageContractBlockIO},
	preflight.ImageRequest{Image: clientImage, Contract: preflight.ImageContractImmutableObjectCache},
)
```

Each `ImageResult` contains the supplied reference, the observed subject image
ID when readable, and the requirement checks. `Verdict()` is `observed` when
all requirements were observed, `unavailable` when one was proved missing, or
`unknown` when a probe did not conclude. An unavailable image check has
`KindImage`; a failed pull, interrupted command, denied helper configuration
or failed native lookup proves no missing image requirement. Such failures
return an error with fixed text. Reports contain no raw probe output or
registry credentials. `ImageReport.Helpers` records confirmed removal and
retains unconfirmed cleanup as a failure.

| Contract | Image requirements and probe behavior |
| --- | --- |
| `ImageContractBlockIO` | The keeper's tool gate, using its root/privileged helper configuration; retains `blockio.image-tools`. No loop device or dm table is allocated by the image probe. |
| `ImageContractNetem` | The network helper's tools, root user and command behavior. No qdisc or route is changed by the image probe. |
| `ImageContractZoneBoundary` | The zone router and route agent executable lookups, using their respective image user and root user. Checks sleep, sh, cat, wc and ip without changing routes. |
| `ImageContractCapture` | The capture helper's own non-root user, tools, tcpdump version and filter compilation. No capture is opened. |
| `ImageContractClock` | The same manifest, checksum and ELF admission as clock instrumentation. Its temporary container is created but never started. |
| `ImageContractNativeCommand` | The actual Python supervisor running a no-op command, including its required Linux process primitives. |
| `ImageContractBootstrap` | The first MON bootstrap's executable lookup, without bootstrapping a MON. |
| `ImageContractRGWMetadata` | The supervised curl lookup used for multisite metadata comparison. Other multisite observations can still use their existing fallback when curl is absent. |
| `ImageContractImmutableObjectCache` | The native-command Python supervisor, Python ctypes/renameat2 binding, flock, cache executable and parent_cache plugin, reported separately. Engine filesystem rename support remains an engine check. |
| `ImageContractObjectstoreTool` | Native-command supervisor and `ceph-objectstore-tool` for OSD store operations such as collecting MON records. |
| `ImageContractBluestoreTool` | Native-command supervisor and `ceph-bluestore-tool` for BlueStore checks. |
| `ImageContractKVStoreTool` | Native-command supervisor and `ceph-kvstore-tool` for key-value store access. |
| `ImageContractMonstoreTool` | Native-command supervisor and `ceph-monstore-tool` for MON store rebuild. |
| `ImageContractMonitorValidation` | Native-command supervisor, `sh`, `cat`, `ceph-kvstore-tool` and `ceph-monstore-tool` in the retained MON daemon image. |
| `ImageContractDashboard` | Native module metadata from a minimal temporary MON/MGR fixture, through the same lookup and refusal as Dashboard startup. No OSD or service is started. |

Dashboard needs `BootstrapImage`, an explicitly supplied matching essential
image for its MON; `Image` is the MGR image under test. Other contracts refuse
`BootstrapImage`. A normal Python interpreter lacks the MGR's native binding,
so file presence or a substitute Python binding cannot establish the native
`CanRun` observation. The `dashboard.cluster` helper entry records the fixture's
aggregate lifetime, including its bridge, run volume and internal version
probe; separate entries identify the observed MON and MGR containers.

```go
report, err := preflight.ObserveImages(ctx, preflight.ImageRequest{
	Image: managerImage, Contract: preflight.ImageContractDashboard,
	BootstrapImage: essentialImage,
})
```

Each request has a two-minute observation budget and a separate 30-second
cleanup budget. The caller can shorten observation with its context.
Operation contracts select only the requirements the named operation uses;
they do not certify the entire role image or predict a successful fixture,
fault or recovery. The [requirement source and cross-repository comparison](../internals/image-requirements.md)
describe how these contracts correspond to the images repository.

### Before detaching a store

For an offline OSD attachment or a shared MON workspace, request
`CapabilityVolumeSubpath` with `Observe`. Both levels report the selected
client’s negotiated Docker API in `Engine.ClientAPI`, respecting
`DOCKER_API_VERSION`. The check requires Linux and API 1.45 or later.
It does not create a mount or test the volume driver. Ordinary MON
`OpenOfflineTool` mounts the whole volume. Omit the subpath capability for
that operation, even when using the same toolkit.

Separately, pass one `ImageRequest` to `ObserveImages` for each tool you
will use in the chosen toolkit. For coordinated MON recovery, also request
`ImageContractMonitorValidation` on the retained MON image. Reopen uses
that image to read the keyring and extract the monmap from an existing or
rebuilt store, even when the rebuild used another image.

Each probe runs a supervised no-op and looks up executables on PATH in a
temporary container. It never runs the store tools or attaches the data.
A missing executable is `unavailable`. An incomplete lookup is `unknown`
with an error. Check the error and helper cleanup before detaching.
Executable presence cannot establish tool version, store compatibility,
successful reopen or client I/O.

## Order of use

1. **Observe** with `preflight.Observe` and the capabilities the test needs.
2. **Decide** from `Report.Verdict`: go on, skip the case on this engine, or
   fail. Do not parse the text.
3. **Keep** the report: `Report.String()` is the summary and the JSON
   encoding of `Report` is the same snapshot.
4. **Start the fixtures.**

The compiled examples (`ceph/preflight/example_test.go`) do all four for the block I/O
delay and EIO profiles and a network profile with selected peers, and for
the kernel RBD and CephFS clients.

## Capabilities

Observe plans the shared prerequisites of each requested capability.
A test that applies a network profile with a `Rate` requests `CapabilityNetworkRate` alone.

| Capability | Constant | Operation | Image field |
| --- | --- | --- | --- |
| `engine` | `CapabilityEngine` | Every fixture; always checked. | none |
| `blockio.delay` | `CapabilityBlockIODelay` | `blockio.Run` and a `blockio.Profile` with a `Delay`. | `BlockIO` |
| `blockio.eio` | `CapabilityBlockIOEIO` | `blockio.Run` and a `blockio.Profile` with `EIO`. | `BlockIO` |
| `network.netem` | `CapabilityNetworkNetem` | Any `fault.NetworkProfile` of `ApplyNetworkProfile`, `ApplyLinkProfile` or `ApplyZoneProfile`. | `Netem` |
| `network.rate` | `CapabilityNetworkRate` | A profile with a `Rate`. | `Netem` |
| `network.packet-faults` | `CapabilityNetworkPacketFaults` | A profile with `Reorder`, `Duplicate` or `Corrupt`. | `Netem` |
| `network.peers` | `CapabilityNetworkPeers` | A profile with a `Peer` or `Peers`. | `Netem` |
| `zone.boundary` | `CapabilityZoneBoundary` | `ceph.WithZoneConfig`: its routers and route agents. | `Zone` |
| `cpu.limit` | `CapabilityCPULimit` | `fault.ApplyCPULimit`. | `Ceph` |
| `io.limit` | `CapabilityIOLimit` | `fault.ApplyIOLimit`. | `Ceph` |
| `memory.limit` | `CapabilityMemoryLimit` | `fault.ApplyMemoryLimit`: `memory.high` and `memory.max`. | `Ceph` |
| `host-network` | `CapabilityHostNetwork` | `ceph.WithHostNetwork` with `Request.HostAddress`. | `Ceph` |
| `capture` | `CapabilityPacketCapture` | `capture.Start`. | `Capture` |
| `ipv6` | `CapabilityIPv6` | `ceph.AddressIPv6` and `ceph.AddressDualStack`; `AddressIPv4MappedIPv6` keeps an IPv4 bridge and needs nothing. | `Ceph` |
| `immutable-object-cache` | `CapabilityImmutableObjectCache` | `rbd.StartImmutableObjectCache` with its default paths. | `Ceph` |
| `volume.subpath` | `CapabilityVolumeSubpath` | Offline OSD attachments and shared MON workspaces. | none |
| `kernel.rbd` | `CapabilityKernelRBD` | A kernel RBD mapping (`rbd device map -o noudev`) from a privileged client container that binds the engine's `/dev`. | `Ceph` |
| `kernel.cephfs` | `CapabilityKernelCephFS` | A CephFS kernel mount (mount(2) of type `ceph`) from a privileged client container. | `Ceph` |

### Kernel RBD preparation

Pass the same `krbd.Config.Filesystem` value to `Request.Filesystem` with
`CapabilityKernelRBD`. A nil interface selects a raw mapping. For a fresh
volume, use e.g. `krbd.Ext4{SizeMiB: 64, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1"}`.
For a clone, set only `Source` on the chosen type (`krbd.Ext4`, `krbd.XFS` or `krbd.Btrfs`).
A typed nil, unsupported configuration or conflicting preparation inputs fail before helper startup.

Both modes check kernel registration for the selected filesystem in addition to the raw mapping checks.
Btrfs clones also need temporary FSIDs. An incomplete probe leaves registration unknown.
Only a fresh volume starts a second helper from `FormatImage`, without devices or network access.
It checks for `mkfs.ext4`, `mkfs.xfs` with GNU `dd`, or `mkfs.btrfs` as appropriate.
With a `FormatterMode` it also checks for `fs-format`, that mode and the tools that `fs-format` runs.

[krbd.Run](rbd-krbd.md) repeats admission. Preflight never creates an
image or checks the actual size, on-disk features, source identity or
snapshot consistency. The test still owns quiescing the source.

## Levels

| Level | What it does | What stays unknown |
| --- | --- | --- |
| `LevelInspect` (the default) | Reads the engine's information. Starts no container, pulls no image and changes nothing. | Every check that needs a helper is `not-run`, so most verdicts are at most `unknown`. The engine information concludes a non-Linux engine for every capability but the CPU limit, the effective API for volume subpaths, and the cgroup version and CFS bandwidth control of the CPU limit. |
| `LevelHelper` | Also starts owned temporary containers, and for `ipv6` a bridge, from `Request.Images`, pulling the images when the engine lacks them. Each runs with the configuration of the operation it checks and runs that operation's probe. | Whatever a probe could not read. |

`Request.Images` names, per field, the image that the checked operation itself
takes: `BlockIO` is `blockio.Run`'s image (`blockio.HelperImage`), `Netem` is
`NetworkProfile.HelperImage` (`fault.NetemHelperImage`), `Zone` is the image
of `ZoneConfig.WithHelperImage` (`fault.NetemHelperImage` qualifies),
`Capture` is `capture.Request.HelperImage` (an image of contract 1 of the
packet-capture extension, such as
`ghcr.io/jsyoo5b/ceph-testcontainers-capture:v1`), and `Ceph` is the
Ceph image of the fixture, such as your aggregate or a role image with
`python3`; for the kernel clients, the client image that maps or mounts. A helper level call needs the field of every requested capability
and refuses a field that no requested capability uses; an inspect call
refuses every field. One call can therefore observe block I/O and network
faults together, each with its own image.

If the engine reports a missing container init binary at helper startup,
the check is unavailable. Install the runtime's init binary on the engine
host (for example, `catatonit` for Podman) and repeat the check.

What each capability's helper does:

| Capability | Helper | Probe |
| --- | --- | --- |
| block I/O | The keeper's privileges: root, privileged, the engine host's `/dev`, no network. | The keeper's probe: image tools, the loop and device-mapper drivers, their control devices and the targets `dmsetup targets` lists. |
| network | The netem helper of the operations: root, `NET_ADMIN` as its only capability, its own bridge network namespace. | The engine must expose `NetworkSettings.SandboxID` for this running helper so a fault can track its target. A missing identity makes every requested network fault unavailable. The operations' netem preflight on the helper's loopback: `NET_ADMIN`, a netem qdisc, and as requested netem's rate, its packet faults, and the `prio` qdisc with a `u32` filter. |
| `zone.boundary` | A router-shaped container with the router's sysctls (`net.ipv4.ip_forward=1`, `send_redirects=0`) and no capability, and a route agent with `NET_ADMIN` only in the router's namespace. | The agent runs `ip` and adds and removes a route on the router's loopback. |
| `cpu.limit` | An idle container of the Ceph image with a limit of half a CPU. | `fault.ApplyCPULimit`'s read of `/proc/1/cgroup`, `cpu.max` and `cpu.stat`, which must show a cgroup namespace of its own and the limit. |
| `io.limit` | A root privileged helper with host PID/cgroup namespaces and no network. | The operation's backing-device resolver and guarded `io.max` apply/read/restore path, on the disposable helper's own cgroup. Removal also clears an interrupted probe. This checks access and settings, not a workload's attribution. |
| `memory.limit` | A root privileged helper with host PID/cgroup namespaces and no network. | The operation's guarded `memory.high` and `memory.max` apply/read/restore path, on the disposable helper's own cgroup. It establishes access and settings, not reclaim, OOM or recovery under a workload. |
| `host-network` | A host-network container of the Ceph image that binds the host address on a port the kernel chooses: `ceph.Run`'s host port reservation, answering each connection with a fixed banner. | This process connects to it with `ceph.Run`'s banner probe and its five-second window. |
| `capture` | The capture helper of `capture.Start`: the image's own user, `NET_RAW` as its only capability, its own bridge network namespace. | The engine must report a sandbox identity for the running helper. Independently, the helper runs `capture.Start`'s probe on the helper's loopback, then a capture opened there for up to two seconds that writes no packets. |
| `ipv6` | A dual-stack bridge created as `ceph.Run` creates it, and an idle container of the Ceph image on it. | The MON bootstrap's address rule: a global IPv6 address of the container. |
| `immutable-object-cache` | An idle container of the Ceph image without extra mounts, which is the engine's container filesystem. | `rbd.StartImmutableObjectCache`'s reservation of the directories for the default cache path and socket, with its atomic `RENAME_NOREPLACE` probe. |
| `kernel.rbd` | An idle container of the Ceph image as root, privileged, with the engine host's `/dev` and no network: the configuration of a mapping's client container. | Reads only: the RBD bus in sysfs, write access to its control file (`add_single_major`, or `add`), the filesystem type at `/dev` and the helper's effective `CAP_SYS_ADMIN` and user namespace. |
| `kernel.cephfs` | The same without the engine's `/dev`: the configuration of a mount's client container. | Reads only: `ceph` in `/proc/filesystems` and the helper's effective `CAP_SYS_ADMIN` and user namespace. |

Neither level applies a fault, installs anything in a fixture container,
creates a loop device or mapping, mounts a filesystem, or loads a kernel
module; the netem, zone and capture probes change only their helpers' own
namespaces. The kernel client probes never write to sysfs, open a device,
map, mount or read the existing RBD mappings, so they make the kernel load
no module even when one is available on disk.
testcontainers can start its reaper for the helpers, as it does for any
fixture.

Each helper is removed on success, failure, timeout and cancellation, with a
fresh 30-second context when the caller's has ended. `Report.Helpers` records
each temporary resource by a fixed name (`blockio.helper`, `network.helper`,
`zone.router`, `zone.agent`, `cpu.helper`, `io.helper`, `memory.helper`,
`host-network.listener`, `capture.helper`, `ipv6.bridge`, `ipv6.helper`,
`immutable-object-cache.helper`, `kernel.rbd.helper`, `kernel.rbd.formatter`, `kernel.cephfs.helper`) and whether its removal was confirmed; when
it was not, it names the container or bridge and `Observe` returns an error
along with the report.

## Reading a report

At helper level, a missing bridge identity makes packet capture `unavailable`
(environment). Failed inspection leaves `capture.sandbox` `unknown` and returns
an observation error. Both cases retain the independent loopback result in
`capture.net-raw`. The image-only check never inspects a bridge.
Schema 1 adds `capture.sandbox` without changing existing keys. Older reports
without this key provide no evidence of bridge identity.

### Checking a saved report

`Report.Verdict` and the text summary describe the checks recorded at observation time.
A saved capture verdict can say `observed` even when only the helper start and NET_RAW checks were recorded alongside the engine checks.
After decoding JSON into a new `preflight.Report`, ask whether it covers the operation your test needs.

```go
capture := report.Coverage(preflight.Operation{Capability: preflight.CapabilityPacketCapture})
for _, gap := range capture.Gaps {
	fmt.Println(capture.Capability, gap.Key, gap.Reason)
}
```

| Result | What it establishes |
| --- | --- |
| A gap such as `capture.sandbox` with reason `missing` | The operation lacks applicable evidence. NET_RAW and other capabilities keep their own results. A gap alone gives no reason to skip for an unavailable environment. |
| No gaps and `Requested == false` | The snapshot did not request the capability. The result is `not-run`. |
| `Complete` and `Verdict == preflight.StateUnavailable` | A check proved a prerequisite absent. Read its kind and guidance, even if dependent checks did not run. |
| `Complete` and `Verdict == preflight.StateUnknown` | The required rows are present. Inspect their individual `unknown` and `not-run` states to see which observations failed or never ran. |
| `Complete` and `Verdict == preflight.StateObserved` | All prerequisites were observed for this operation at that time. |

Coverage checks each required key and its association with the selected capability, including shared engine gates.
Duplicate rows, unrecognized states, an unsupported schema and mismatched associations leave gaps.
Inspect-only reports can cover engine information and volume subpath checks.
They leave `inspect-only` gaps for checks that need helpers, including host reachability.
The comparison runs locally without validating a live request, starting helpers or contacting Docker.

Specify the kernel RBD probe explicitly when comparing a mapping.

```go
clone := report.Coverage(preflight.Operation{
	Capability: preflight.CapabilityKernelRBD,
	RBD:        preflight.RBDProbe{Mode: "clone", Filesystem: "btrfs"},
})
```

Schema 1 records the probe in `rbd` with mode `raw` for a mapping alone, or `clone` or `fresh` with filesystem `ext4`, `xfs` or `btrfs`.
The mode and filesystem must match exactly.
Fresh preparation checks for a formatter, while a Btrfs clone checks temporary FSID support during registration.
The registration key alone cannot distinguish these probes or separate ext4 from XFS.
An older report without the probe identity leaves a gap even for a raw mapping.
The report omits formatter references, source names and caller image inputs.

Check `CollectionFailures` and `CleanupFailures` separately across the snapshot, even with a complete positive result.
They identify failed checks and helpers with unconfirmed removal.
The intentional `unknown` for host reachability at inspect level is outside the failure list.
Keep the error returned by `Observe` for its cause and see `Report.Helpers` for cleanup details.
Decide whether the environment and images still match and whether to probe again, run, skip or fail.
Coverage cannot predict a successful mapping or capture.

### Check keys and outcomes

Each check has a stable key, a state, the source that observed it, and for an
unavailable one its kind and guidance. `Report.Lookup` takes the key as a
`CheckKey` constant:

| Key | Capabilities | Prerequisite |
| --- | --- | --- |
| `engine.info` | all | The selected engine answered with its information. |
| `volume.subpath` | `volume.subpath` | Effective client API supports `VolumeOptions.Subpath`. |
| `engine.os` | all but `engine` and `cpu.limit` | A Linux engine. |
| `blockio.helper-start` | block I/O | The helper started with the keeper's privileged configuration. |
| `blockio.image-tools` | block I/O | The helper image has the probe's tools. |
| `blockio.drivers` | block I/O | The engine kernel registers the loop and device-mapper drivers. |
| `blockio.control-access` | block I/O | Their control devices can be read and written. |
| `blockio.target.linear` | block I/O | `dmsetup targets` lists `linear`. |
| `blockio.target.delay` | `blockio.delay` | `dmsetup targets` lists `delay`. |
| `blockio.target.error` | `blockio.eio` | `dmsetup targets` lists `error`. |
| `network.helper-start` | network | The netem helper started with `NET_ADMIN` on a bridge. |
| `network.net-admin` | network | The helper holds `NET_ADMIN` and tc may use it. |
| `network.netem` | network | The engine reports the running helper’s sandbox identity, then tc adds, shows and removes a netem qdisc. |
| `network.rate` | `network.rate` | netem keeps a rate and a queue limit. |
| `network.packet-faults` | `network.packet-faults` | netem keeps reorder, duplicate and corrupt with their correlations. |
| `network.peers` | `network.peers` | The kernel has the `prio` qdisc and the `u32` classifier. |
| `zone.router-start` | `zone.boundary` | The engine starts a container with the router's sysctls. |
| `zone.route-agent` | `zone.boundary` | A `NET_ADMIN` agent changes a route with `ip`. |
| `cpu.cgroup-v2` | `cpu.limit` | The engine reports cgroup v2. |
| `cpu.cfs-quota` | `cpu.limit` | The engine reports CFS bandwidth control. |
| `cpu.controller` | `cpu.limit` | A limited container has a cgroup namespace of its own whose `cpu.max` shows the limit. |
| `io.controller` | `io.limit` | A backing device is resolved and all four `io.max` keys are applied, read back and restored through the operation's helper path. |
| `memory.controller` | `memory.limit` | `memory.high` and `memory.max` are applied, read back and restored through the operation's guarded helper path. |
| `host-network.address` | `host-network` | A host-network container binds the host address on the Docker host. |
| `host-network.reach` | `host-network` | This process reaches that listener and reads its banner. |
| `capture.helper-start` | `capture` | The capture helper started with `NET_RAW`. |
| `capture.sandbox` | `capture` | The engine exposes `NetworkSettings.SandboxID` so capture can track a bridge target's namespace. |
| `capture.net-raw` | `capture` | tcpdump opens a capture with `NET_RAW`. |
| `ipv6.bridge` | `ipv6` | The engine creates a dual-stack bridge. |
| `ipv6.address` | `ipv6` | A container on it has a global IPv6 address. |
| `immutable-object-cache.helper-start` | `immutable-object-cache` | The probe's container started. |
| `immutable-object-cache.cache-path` | `immutable-object-cache` | `RENAME_NOREPLACE` works where the default cache path is staged. |
| `immutable-object-cache.socket-directory` | `immutable-object-cache` | `RENAME_NOREPLACE` works in the default socket's directory. |
| `kernel.rbd.helper-start` | `kernel.rbd` | The helper started with the privileged configuration and the engine's `/dev`. |
| `kernel.rbd.driver` | `kernel.rbd` | The engine kernel registers the rbd driver, as a module or built in: `/sys/bus/rbd` exists. |
| `kernel.rbd.control` | `kernel.rbd` | The bus control file that `rbd device map` writes is writable; it is never written. |
| `kernel.rbd.devices` | `kernel.rbd` | The helper's `/dev` is a devtmpfs, where the kernel creates `/dev/rbdN` without udev. |
| `kernel.rbd.privileges` | `kernel.rbd` | The helper holds `CAP_SYS_ADMIN` in the initial user namespace. |
| `kernel.rbd.filesystem` | `kernel.rbd` with a filesystem | The selected filesystem type is registered. |
| `kernel.rbd.formatter` | `kernel.rbd` with a fresh volume | The formatter image provides the selected mkfs tool. |
| `kernel.cephfs.helper-start` | `kernel.cephfs` | The helper started with the privileged configuration. |
| `kernel.cephfs.filesystem` | `kernel.cephfs` | The engine kernel registers the `ceph` filesystem type, as a module or built in. |
| `kernel.cephfs.privileges` | `kernel.cephfs` | The helper holds `CAP_SYS_ADMIN` in the initial user namespace. |

`krbd.Run` and `kernelmount.Run` check the same kernel prerequisites in their
own helper. A refusal wraps a `kernelclient.GateError` whose `Key` is a
`kernelclient.GateKey` with the key of the check above, such as
`kernelclient.GateRBDDriver` for `kernel.rbd.driver`, and whose `State` is
`kernelclient.GateUnavailable` or `kernelclient.GateUnknown`, with the text
of `StateUnavailable` or `StateUnknown`. Compare
`preflight.CheckKey(gate.Key)` with a check key, or `gate.Key` with the
`kernelclient` constant.

The source is `SourceEngineInfo` (`engine-info`), `SourceHelperStart`
(`helper-start`) or `SourceHelperProbe` (`helper-probe`). The states and
kinds are the `State` and `Kind` constants:

| State | Meaning |
| --- | --- |
| `observed` (`StateObserved`) | The prerequisite was observed. |
| `unavailable` (`StateUnavailable`) | An observation proved it missing. Kind `environment` (`KindEnvironment`) is an engine, kernel or privilege limit, which operations report as `ceph.ErrEnvironmentUnavailable`; kind `image` (`KindImage`) is the block I/O helper or fresh RBD formatter image, reported as `ceph.ErrImageCapability`. |
| `unknown` (`StateUnknown`) | The observation failed or was inconclusive. It proves nothing either way. |
| `not-run` (`StateNotRun`) | The check was not run at this level, or a gate before it was not observed. |

Engine checks use the operation's criteria for
`ceph.ErrEnvironmentUnavailable`. Image checks in `Observe` cover the
block I/O helper and the formatter for a fresh RBD volume. An image that
cannot run an engine probe (for example, a capture helper running as root)
leaves that engine check `unknown`, with guidance to use a suitable image. The
operation refuses such an image with `ceph.ErrImageCapability`. Where a
probe would read an image's failure as the engine's, the helper first
establishes that the image runs it: the CPU limit probe runs `cat`, and the
IPv6 probe requires `hostname -i` to list addresses before it applies the
bootstrap's refusal.

`Observe` returns an error with the report for every `unknown` check that a
failed observation left, and for a helper whose removal was not confirmed.
`unavailable` and `not-run` checks come without an error, and so does
`host-network.reach` at `LevelInspect`, which is `unknown` by design with
guidance for the engine at hand.

`Report.Verdict` is `unavailable` when any check of a capability is,
otherwise `unknown` when one is unknown or not run, otherwise `observed`.
Cases that are easy to read wrongly:

- A successful `dmsetup targets` without `delay` proves the target missing,
  so `blockio.delay` is unavailable while `blockio.eio` stays eligible. A
  `dmsetup targets` that fails proves nothing: the targets are `unknown`.
- An engine that refuses a helper's configuration makes its start check
  unavailable, because the operation needs the same configuration, and leaves
  the checks after it `not-run`. The helper's image is provided before the
  container is created, so a registry that refuses the pull is the image's:
  the check is `unknown` with an error, never a refused configuration. An engine that refuses a network helper's
  `tc` with "Operation not permitted" makes `network.net-admin` unavailable.
- At `LevelInspect`, `host-network.reach` stays `unknown` on any Linux
  engine: Docker Desktop does not expose its host networking setting, and
  only the path itself proves it. The guidance names the usual cause for the
  engine (Desktop, a remote engine with a loopback address, or a process
  inside a bridge-networked container).
- `immutable-object-cache` observes the engine's container filesystem. A path
  that the caller mounts into the client is another filesystem, which
  preflight does not observe and `rbd.StartImmutableObjectCache` still checks.
- `kernel.rbd` and `kernel.cephfs` are judged apart: a kernel with only the
  `ceph` filesystem type registered leaves `kernel.cephfs` eligible while
  `kernel.rbd` is unavailable. A driver that is not registered is
  unavailable even when its module is on the engine's disk, because a map or
  mount, not the library, would load it. A helper image without `python3`
  leaves the kernel checks `unknown` with a `ceph.ErrImageCapability` error,
  an engine that refuses the privileged helper makes the start check
  unavailable, and a rootless engine, whose helper runs in a user namespace,
  makes the privilege check unavailable. Evidence that the probe could not
  read, such as an unreadable `/proc/filesystems`, is `unknown` with an error
  and never proves a driver missing.
- `observed` for a kernel client establishes its prerequisites only: not that
  a map or mount succeeds, that an image's features suit krbd, or that Ceph
  authentication works. The report is a snapshot; an operation that maps or
  mounts still checks again.

`observed` never certifies that a device can be created, that a fault takes
effect, that a client sees EIO or that Ceph recovers. The native scenarios of
each feature prove those effects.

## Engine facts

`Report.Process` is the platform of the Go test process and
`Report.Engine` that of the engine, which differ for Docker Desktop and for
a remote engine. A requested subpath check records the effective Docker client API version in `client_api`.
The engine facts are an allowlist: server version, OS type,
architecture, kernel version, operating system, cgroup version, CFS bandwidth
control, the storage driver's name, whether it is Docker Desktop, a WSL 2
backend when the engine reports one, rootless and user namespace security
options, and the transport scheme of the endpoint (`unix`, `npipe`, `tcp`,
`ssh`, `http`, `https`). A fact the engine did not report is unknown, and so
is every fact of an engine whose information was not read. The storage
driver is a hint for the immutable object cache, not a verdict. The report
never holds the endpoint, a host name, an address, a port, a path, a MAC
address, a namespace identifier, a credential, the environment or a raw
engine or probe response, and `Observe`'s errors carry fixed texts and the
context error only. `Request.HostAddress` stays with the caller.

Preflight uses the engine Testcontainers Go selects for this process.
It checks `tc.host` in `~/.testcontainers.properties`, then `DOCKER_HOST`,
then a host supplied through the Go context before trying the default socket.
Changing the Docker CLI context alone does not select the engine for tests.

Testcontainers Go caches that selection for the process, so a fixture started
next uses the same engine, and an engine it found unreachable stays
unreachable for the process. The engine is `unavailable` only when every
candidate endpoint failed to connect. An endpoint that answered with an
error, a selection that found no candidate and a runtime provider that
failed are `unknown`, with an error. Every `Observe` reads the engine again.

## Changing the engine

The library changes no kernel, Docker Desktop or daemon setting. To provide
what a report finds missing:

- On Docker Desktop, [Prepare the engine kernel](desktop-setup.md#prepare-the-engine-kernel)
  inspects and prepares the `loop`, `dm` and `dm-delay` features of the
  engine VM; the same guide covers WSL 2. Host networking is a Desktop
  setting (Settings > Resources > Network).
- On a Linux engine, the host administrator loads `loop`, `dm_mod` and
  `dm_delay` for block I/O, `sch_netem`, `sch_prio` and `cls_u32` for
  network profiles, and `rbd` or `ceph` for the kernel clients. On Docker
  Desktop, load the kernel clients as
  [The kernel RBD and CephFS clients](desktop-modules.md#the-kernel-rbd-and-cephfs-clients)
  describes.
- A rootless engine, user-namespace remapping, an authorization plugin or a
  restricted runtime can refuse privileged containers, drop `NET_ADMIN` or
  `NET_RAW`, or leave the cpu controller undelegated; use an engine that
  allows what the capability needs.
- An engine without an IPv6 address pool for bridges needs one in its
  `default-address-pools`.

See [Fault injection](fault-injection.md) for the faults
themselves and [Host networking](host-network.md) for the
host-mode path.

`CapabilityMemoryLimit` checks the privileged helper's generation-bound
`memory.high` and `memory.max` write/read/restore path on its own disposable
cgroup at helper level. It uses `Images.Ceph` with Python 3 and sleep and
requires cgroup v2 plus host PID/cgroup namespace access. Missing controls or
positively denied access are unavailable; failed or incomplete probes are
unknown. This prerequisite check does not claim that a workload experienced
reclaim or OOM, which needs native workload and outcome evidence.
