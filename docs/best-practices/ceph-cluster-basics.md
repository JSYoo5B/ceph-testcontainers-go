# Ceph cluster basics

A test starts its own cluster with `ceph.Run(ctx, cephImage, opts...)`,
registers it for cleanup before checking the error, prepares the state it needs,
and hands connection details to the SUT. The service packages (`rbd`, `cephfs`,
`rgw` and the mirror and multisite packages) build on such a cluster.

Snippets run inside a test function whose `ctx` has a deadline. A state that never
arrives then fails the test, and its cleanup still runs. The test binary needs a
longer [`-timeout`](README.md#give-the-test-binary-enough-time) for that:

```go
// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
// ends the process first, without the error of the wait and without cleanup.
ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
defer cancel()
```

Fragments that do not show their own `Run` use the `cluster` of the basic test, and the
monitor replacement uses a `client` container attached with `cluster.WithClient()`.

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## The basic test

```go
func TestService(t *testing.T) {
	// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
	// ends the process first, without the error of the wait and without cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, err := ceph.Run(ctx, cephImage,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(
			ceph.PoolConfig{Name: "app-data", Application: "rados"})),
	)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	// Run does not wait for clean placement groups.
	observer, err := ceph.Observe(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	// Hand-off: a container attached with the admin identity, or the
	// configuration and keyring for a client with network access to all daemons.
	cfg, err := cluster.ConnectionConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = cfg // cfg.Conf and cfg.Keyring for the SUT; do not log the keyring

	// ... run the SUT ...

	// Verification: a typed observation, or the raw CLI when none exists.
	pool, err := cluster.Pool(ctx, "app-data")
	if err != nil {
		t.Fatal(err)
	}
	usage, err := pool.Usage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = usage
	out, err := cluster.Ceph(ctx, "df", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	_ = out
}
```

Give each test its own cluster. Use `ClusterConfig.WithPools` for pools that
exist from the start, or `CreatePool` for a pool the test creates explicitly.
`ceph.Observe` returns an `Observer` that holds no resource; it carries the
readiness waits (`WaitForClean`, `WaitForPGClean`, `WaitForQuorum`,
`WaitMGRModuleReady`) and the cluster-wide reads. Health, PG statistics and
usage are reported asynchronously, so poll them with a deadline. To check one
observation against a stated condition, use the `ceph/expect` package; see
[Verification and Diagnostics](verification-and-diagnostics.md).

The fixture is a small test cluster, and some defaults differ from a stock
cluster: 8 PGs per pool with the autoscaler off, size `min(2, initial OSDs)`
and min_size 1, replica-1 pools allowed, a 1 GiB sparse BlueStore file per OSD
and a one-second `mgr_stats_period`. The default CRUSH rule places replicas on
distinct OSDs, not distinct hosts. The
[configuration guide](../guides/ceph-configuration.md#fixture-defaults-that-differ-from-a-stock-cluster)
lists them with the option that changes each one.

## Attach a client with a restricted identity

Create an identity limited to one pool and namespace, attach a container that
only has that identity's keyring, and verify the limits with a fresh connection.

```go
reader, err := cluster.CreateClient(ctx, "reader", ceph.ClientCaps{
	Mon: "allow r",
	OSD: "allow r pool=app-data namespace=tenant-a",
})
if err != nil {
	t.Fatal(err)
}
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
client, err := testcontainers.Run(ctx, facts.Images.Client,
	reader.WithIdentity(),
	ceph.WithIdleEntrypoint(),
)
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
// The container has /etc/ceph/ceph.conf and only this identity's keyring.
// The client selects the identity itself:
// rados --id reader -p app-data -N tenant-a ls
// Writes, other namespaces and other pools are denied with EPERM.

// Widen the identity; the key stays the same. Omitted services lose their caps.
if err := reader.UpdateCaps(ctx, ceph.ClientCaps{
	Mon: "allow r",
	OSD: "allow rw pool=app-data namespace=tenant-a",
}); err != nil {
	t.Fatal(err)
}
caps, err := reader.Capabilities(ctx) // what the MONs hold now
if err != nil {
	t.Fatal(err)
}
_ = caps
// Use a new client process to observe the change; existing sessions may keep
// their old tickets for a while.
if err := reader.Remove(ctx); err != nil {
	t.Fatal(err)
}
```

The attached container belongs to the test: terminate it before the cluster,
which `CleanupContainer` does because it was registered later. `CreateClient`
refuses an existing identity instead of changing it. For key rotation,
temporary revocation (`Revoke` and its restoration handle) and key types, see
[Cluster operations](../guides/ceph-operations.md).

## Create an erasure-coded data pool for RBD images

RBD keeps image metadata in a replicated pool and can store data in an EC pool
that allows overwrites.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3).WithPools(ceph.PoolConfig{
		Name: "rbd-data", Application: "rbd",
		ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true},
	})),
	rbd.WithPools(ceph.PoolConfig{Name: "rbd-meta"}), // replicated, rbd pool init
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
// In a WithClient container:
// rbd create --size 64M --data-pool rbd-data rbd-meta/volume
```

`K+M` OSDs (three here) are needed because each shard goes to a distinct OSD.

## Simulate failure domains with CRUSH hosts and racks

Logical hosts, racks, roots and device classes let you test placement rules and
domain failures on one Docker engine.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(
		ceph.OSDConfig{Host: "host-a", Rack: "rack-a", Root: "tc-storage", DeviceClass: "fast"},
		ceph.OSDConfig{Host: "host-b", Rack: "rack-b", Root: "tc-storage", DeviceClass: "fast"},
		ceph.OSDConfig{Host: "host-c", Rack: "rack-c", Root: "tc-storage", DeviceClass: "fast"},
	).WithPoolDefaults(3, 2).WithDefaultCRUSHRoot("tc-storage")),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "by-host", Application: "rados",
	FailureDomain: "host", CRUSHRoot: "tc-storage", DeviceClass: "fast",
})
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
// Each PG now has one replica per host. Stopping the only OSD of host-a takes
// that whole failure domain down; with min_size 2 the pool stays writable.
_ = pool
```

Verify the hierarchy with `cluster.Ceph(ctx, "osd", "tree", "--format", "json")`
or `"osd", "find", "<id>"`.

## Place one cluster in regional zones

Logical availability zones put the daemons and clients of one cluster on both
sides of a routed boundary, so a test can check which replica or gateway a
service uses across zones and what it does when the boundary is slow or cut.

```go
zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(fault.NetemHelperImage)
layout := ceph.ClusterConfig{}.WithInitialOSDs(
	ceph.OSDConfig{Zone: "a", Host: "a-0"}, ceph.OSDConfig{Zone: "a", Host: "a-1"},
	ceph.OSDConfig{Zone: "b", Host: "b-0"},
).WithPoolDefaults(2, 1)
cluster, err := ceph.Run(ctx, cephImage, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(layout))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "regional", Application: "rados", Replicas: 2, MinSize: 1, FailureDomain: "zone",
})
if err != nil {
	t.Fatal(err)
}
_ = pool // each replica is in a distinct zone

// A client container needs a zone, given after the attachment option.
client, err := testcontainers.Run(ctx, cephImage,
	cluster.WithClient(), cluster.WithZone("b"), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err) // a live container returned with the error is still terminated
}

// Verification of the topology: zones, routers, members and the containers
// that belong to no zone.
layoutNow, err := cluster.Zones(ctx)
if err != nil {
	t.Fatal(err)
}
if len(layoutNow.Unzoned) != 0 {
	t.Fatalf("containers outside every zone: %v", layoutNow.Unzoned)
}
```

- MONs and MGRs default to the quorum zone. Use `WithMonitorZones` and `WithManagerZones` to spread them by name.
  Use `WithMDSZones` and `WithGatewayZones` for MDS and RGW placement.
  A shared CLI follows mon.a.
  A separate CLI and unqualified services stay in the default zone. Every OSD names its zone, initial or added; Run
  refuses `WithOSDCount`, host networking and address families other than
  IPv4 with zones.
- A cross-zone packet crosses exactly one router, the one of the zone it
  leaves; traffic within a zone goes directly. `fault.ApplyZoneProfile` delays
  or cuts what one router forwards; see [Fault and Condition Reproduction](fault-and-condition-reproduction.md).
- The fixture places the client's container, not its Ceph configuration. Set
  the client's own `crush_location` (for example `zone=b`) when the SUT should
  read from local replicas.
- With the concentrated placement above, a cut leaves zone b without a MON.
  `ZoneLayout.DownReporters` and `ReporterSubtree` report the native
  down-reporter policy that decides when the far OSDs are marked down.

See [Regional zones](../guides/regional-zones.md).

## Start without OSDs, then add storage

```go
cluster, err := ceph.Run(ctx, cephImage, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
// MON and MGR are up; the application can be tested before storage exists.
// Pool defaults stay size 2, min_size 1.
for range 2 {
	if _, err := cluster.AddOSD(ctx); err != nil {
		t.Fatal(err) // a non-nil partial OSD is still owned by the cluster
	}
}
if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "application", Application: "rados"}); err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
```

`CreatePool` before any OSD exists is refused by the failure-domain check.

## Start without a manager

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialManagers().WithPools(ceph.PoolConfig{Name: "application", Application: "rados"})),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
// MON quorum and both OSDs are up and in; the pool exists. Direct RADOS I/O
// works, MGR-backed commands and PG statistics do not.
if _, err := cluster.AddManager(ctx, "a"); err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
```

For a MON-only phase, drop `WithPools` and use
`ceph.ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs()`, because
`WithNoInitialOSDs` refuses initial pools; create the pool with `CreatePool`
after `AddOSD`. You can add the first manager before or after the first OSD.

## Reproduce a minimal legacy placement setup

A client that implements only the oldest CRUSH and placement features can be
tested against one MemStore OSD, a legacy CRUSH map and a pool with one PG, one
replica and no `hashpspool` flag on any pool. The fixture has no option for a
hand-written CRUSH map; install it with the native tools, as below. `crushtool`
is in the official image and the published client and essential images.

```go
// Ceph creates the MGR's .mgr pool with the MON's default flags, so turn
// the hashpspool default off before any pool exists.
legacyPools := filepath.Join(t.TempDir(), "legacy-pools.conf")
if err := os.WriteFile(legacyPools, []byte("[global]\nosd_pool_default_flag_hashpspool = false\n"), 0o644); err != nil {
	t.Fatal(err)
}
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithPoolDefaults(1, 1)),
	ceph.WithOSDStorage(ceph.OSDStorage{}.WithObjectStore(ceph.OSDMemStore).WithBlockSize(256<<20)),
	ceph.WithConfigFile(legacyPools),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}

// Keep OSDs from moving themselves into host buckets or setting a device
// class when they start, so the installed map stays as written.
for _, name := range []string{"osd_crush_update_on_start", "osd_class_update_on_start"} {
	if _, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "osd", Name: name, Value: "false"}); err != nil {
		t.Fatal(err)
	}
}
const legacyMap = `tunable choose_local_tries 2
tunable choose_local_fallback_tries 5
tunable choose_total_tries 19
tunable chooseleaf_descend_once 0
tunable chooseleaf_vary_r 0
tunable chooseleaf_stable 0
tunable straw_calc_version 0
device 0 osd.0
type 0 osd
type 10 root
root default {
    id -1
    alg straw
    hash 0
    item osd.0 weight 1.00000
}
rule replicated_rule {
    id 0
    type replicated
    step take default
    step choose firstn 0 type osd
    step emit
}
`
control, err := cluster.ControlContainer(ctx)
if err != nil {
	t.Fatal(err)
}
if err := control.CopyToContainer(ctx, []byte(legacyMap), "/tmp/crush.txt", 0o644); err != nil {
	t.Fatal(err)
}
if code, _, err := control.Exec(ctx, []string{"crushtool", "-c", "/tmp/crush.txt", "-o", "/tmp/crush.bin"}); err != nil || code != 0 {
	t.Fatalf("crushtool exited %d: %v", code, err)
}
if _, err := cluster.Ceph(ctx, "osd", "setcrushmap", "-i", "/tmp/crush.bin"); err != nil {
	t.Fatal(err)
}

pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "legacy", PGNum: 1, Replicas: 1, MinSize: 1, NoHashPSPool: true, Application: "rados",
})
if err != nil {
	t.Fatal(err)
}
_ = pool // hand the pool name to the client under test

// Verification: no pool, .mgr included, keeps the hashpspool flag.
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
pools, err := observer.Pools(ctx)
if err != nil {
	t.Fatal(err)
}
for _, p := range pools {
	state, err := p.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(state.Flags, "hashpspool") {
		t.Fatalf("pool %s has flags %q", state.Name, state.Flags)
	}
}
```

- While any pool has `hashpspool`, the MON requires the `OSDHASHPSPOOL`
  feature of every client and refuses a client without it when it opens its
  MON session. `NoHashPSPool` clears the flag only on the pool it creates;
  the configuration file keeps it off `.mgr` and every later pool. The loop
  at the end checks every pool once `.mgr` exists.
- `CreatePool` adds its own rule, `tc-<pool>-replicated`, which with the
  default `osd` failure domain also chooses OSDs directly. To use the map's
  `replicated_rule`, create the pool with `cluster.Ceph(ctx, "osd", "pool",
  "create", ...)` instead; such a pool is not one that `Pool.Remove` removes.
- The legacy tunables lower the features a client needs to read the CRUSH map.
  Switching to modern tunables later (`ceph osd crush tunables optimal`) raises
  them again, which tests a client's refusal of unsupported features.
- Ceph reports `POOL_NO_REDUNDANCY` for a pool with one replica; `WaitForClean`
  still passes.

## Keep OSD storage small

Small logical files keep disk and tmpfs usage low. Select the skip policy for
mClock's automatic startup benchmark in the same storage value: native
calibration writes about 400 MiB of prefill objects and can exhaust a small
file even without client data.

```go
storage := ceph.OSDStorage{}.
	WithBlockSize(64 << 20).
	WithInMemory(256 << 20). // optional; omit for container-local sparse files
	WithStartupBenchmark(ceph.OSDBenchmarkSkip)
cluster, err := ceph.Run(ctx, cephImage, ceph.WithOSDStorage(storage))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
// The policy also reaches OSDs that AddOSD starts later.
if _, err := cluster.AddOSD(ctx); err != nil {
	t.Fatal(err)
}
```

`OSDBenchmarkSkip` sets only `osd_mclock_skip_benchmark=true`, as a
command-line value of every owned OSD: the initial ones, those of `AddOSD`, a
restarted container and a reopened store. It takes precedence over
`WithConfigFile` and the MON configuration database, so `override.SetConfig`
cannot change it. The scheduler and its configured capacities stay as they
are. Omit the policy to keep Ceph's normal configuration precedence, or select
`OSDBenchmarkNative` when calibration is part of the behavior under test.
MemStore OSDs never run the benchmark. See
[OSD startup calibration](../guides/osd-startup-benchmark.md).

Known-good pairs for a workload of a few MiB, including OSD restarts, backfill to
a third OSD and the removal of an original OSD, are 64 MiB OSDs with a 256 MiB
shared cap, 128 MiB with 512 MiB, 256 MiB with 1 GiB, and 512 MiB with 2 GiB.
Size both bounds for your own workload with headroom for replicas, metadata and
recovery. The three limits are independent:

| Resource | Bounded by | Includes |
| --- | --- | --- |
| Logical storage per OSD | `OSDStorage.WithBlockSize` | BlueStore data, metadata and temporary writes inside each file |
| Shared RAM backing | `OSDStorage.WithInMemory` | Allocated tmpfs pages of all OSD files |
| Process memory | Docker host or VM limits and daemon settings | MON, MGR, OSD and client memory |

`WithInMemory` needs a Linux Docker engine with local tmpfs volume support; the
volume shares the Docker daemon's memory with every daemon, and deleting Ceph
objects does not necessarily release its pages. Confirm a running OSD's
effective value with
`cluster.Ceph(ctx, "config", "show", "osd.0", "osd_mclock_skip_benchmark")`.

## Keep daemon stores across container replacement

With volume-backed stores a test can replace a daemon's container and keep its
data, for example to start one daemon from another image or to check what the
SUT sees while a daemon is gone.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithOSDCount(3)),
	ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
	ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}

// A MON moves to a new container on the store and address it keeps; its name,
// rank and monmap entry do not change.
monitors, err := cluster.Monitors(ctx)
if err != nil {
	t.Fatal(err)
}
monB, err := monitors[1].Replace(ctx) // add ceph.DaemonOptions{}.WithImage(ref) for another image
if err != nil {
	t.Fatal(err) // a non-nil handle returned with the error still owns the store
}
_ = monB // the old handle is stale

// Hold noout so that Ceph does not mark the detached OSD out.
noout, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
detached, err := osds[0].Detach(ctx) // container removed; store and registration kept
if err != nil {
	t.Fatal(err)
}
// ... run the SUT while the OSD is down ...
osd0, err := detached.Reopen(ctx) // same ID, UUID and placement
if err != nil {
	t.Fatal(err)
}
_ = osd0
if err := noout.Restore(ctx); err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
```

- `Replace` refuses a replacement that would leave fewer than a majority of the
  monmap in quorum and waits for the MON to rejoin. Replacing MON a removes the
  cluster's embedded container; fixture commands then use the control
  container. The MON volumes need IPv4 addresses.
- `OSDStorage.WithVolume` keeps OSD directories in one owned Docker volume and
  is the only backend on which `Detach` retains a store. It cannot be combined
  with MemStore or `WithInMemory`. Detach only an OSD that is up.
- `Terminate` removes every volume, detached stores included.

See [Cluster operations](../guides/ceph-operations.md)
for the refusals and the recovery from a failed `Replace` or `Reopen`.

## Replace every monitor and refresh clients

Rolling replacement adds a new monitor before removing an old one, so quorum is
never at risk. Owned daemons are updated automatically; your client containers
are not.

```go
cluster, err := ceph.Run(ctx, cephImage, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)))
// ... CleanupContainer, error check, client container `client` with WithClient()
original, err := cluster.Monitors(ctx) // a, b, c
if err != nil {
	t.Fatal(err)
}
for i, name := range []string{"d", "e", "f"} {
	if _, err := cluster.AddMonitor(ctx, name); err != nil {
		t.Fatal(err)
	}
	if err := original[i].Remove(ctx); err != nil {
		t.Fatal(err)
	}
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForQuorum(ctx); err != nil {
	t.Fatal(err)
}
// Running sessions follow the monmap; a restarted client reads ceph.conf.
if err := cluster.RefreshClientMonitorConfig(ctx, client); err != nil {
	t.Fatal(err)
}
// For a client you configure yourself, write the new mon_host value.
addresses, err := observer.MonitorBootstrapAddresses(ctx)
if err != nil {
	t.Fatal(err)
}
t.Log("mon_host =", addresses)
```

For [RBD Mirror](rbd-mirror.md), call `RefreshMonitorConfig(ctx)` and then `RebootstrapPeer` to update the destination peer's source `mon_host`.
For [CephFS Mirror](../guides/cephfs-mirror.md#update-the-mirror-after-topology-changes), call `RefreshMonitorConfig(ctx)` for source MONs and `RefreshPeerMonitorConfig(ctx)` for destination MONs.

## Run from role images and check the release

The official image supplies every role. An `ImageSet` selects a smaller image for each role instead; a
role a feature needs never falls back to another image.

```go
const repo, tag = "ghcr.io/jsyoo5b/ceph-testcontainers-", ":official-20.2.6"
images := ceph.ImageSet{
	Essential: repo + "essential" + tag, // MON, MGR, OSD and the control CLI
	Client:    repo + "client" + tag,    // rados, rbd and the Python bindings
}
cluster, err := ceph.Run(ctx, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
t.Log("release", facts.CephVersion, "client image", facts.Images.Client)
// Start the SUT's client container from facts.Images.Client: with split role
// images the essential image is not a client image.
```

- `Run`'s image argument is empty, or the set's essential image. `All`
  supplies every role and may be combined only with `MGR`.
- `CephFS`, `RBDAux` and `RGW` are required only when the cluster uses that
  feature (for example `cephfs.WithFilesystems` or `rgw.WithGateways`); a
  missing one is an error. `MGR` defaults to the essential image; set it to an
  image of the same release with additional manager modules.
- `FactsOf` reports the release that the first MON's `ceph --version` printed.
  A daemon started with `DaemonOptions.WithImage` or `OSDOptions.WithImage`
  reports its own release through its handle's `Version`.
- The module passes image references to Docker unchanged and does not pull a
  tag again. Pass a digest reference for one exact build. Combine only images
  of one release. When a tool of the image lacks a feature, such as a Cephx key
  type, the call fails with `ceph.ErrUnsupported` before any change.

See
[Releases and images](../guides/releases-and-images.md)
for the release differences and image requirements.

## Connect a native client in host mode

On a Linux Docker host, host mode lets a test process use go-ceph or librados
directly:

```go
cluster, err := ceph.Run(ctx, cephImage, ceph.WithHostNetwork())
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
cfg, err := cluster.ConnectionConfig(ctx)
if err != nil {
	t.Fatal(err)
}
// Write cfg.Conf and cfg.Keyring to files and point librados at them.
_ = cfg
```

See [Host networking](../guides/host-network.md) for remote engines, Docker
Desktop and port selection.

## Run a cluster that accepts only encrypted connections

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
cfg, err := cluster.ConnectionConfig(ctx)
if err != nil {
	t.Fatal(err)
}
// Hand cfg.Conf and cfg.Keyring to the client under test (for example an
// independent Messenger v2 implementation), or attach a container with
// cluster.WithClient() / client.WithIdentity(...).
_ = cfg
```

The client must reach the advertised addresses: run it in a `WithClient`
container, or use host mode.
