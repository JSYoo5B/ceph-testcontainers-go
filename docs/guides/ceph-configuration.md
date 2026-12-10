# Ceph cluster configuration

Concepts of `ceph.Run`'s configuration that span several options. Each
option's own contract, defaults and refusals are in its godoc
(`go doc github.com/JSYoo5B/ceph-testcontainers-go/ceph`, or
[pkg.go.dev](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph));
the [package README](../../ceph/README.md) gives the usual order of use, and
[Releases and images](releases-and-images.md) the image roles.

## Composition model

Ceph settings are grouped into plain values with chainable, value-returning
methods (`ClusterConfig`, `OSDStorage`, `NetworkConfig`, `ImageOptions`,
`ZoneConfig`, `ClockConfig`, `MonitorStorage`), each passed to `Run` through
its one option function (`WithClusterConfig`, `WithOSDStorage`,
`WithNetworkConfig`, `WithImageOptions`, `WithZoneConfig`, `WithClockConfig`,
`WithMonitorStorage`). Docker and
container execution policy (`WithHostNetwork`, `WithStartupTimeout`) and the
testcontainers-style `WithConfigFile` stay option functions, as do `WithAuth`
and the service options of the `rbd`, `cephfs` and `rgw` packages.

A grouped value records which fields were set, so an explicit setting differs
from an unspecified one. Within one value a later call replaces an earlier
one; `Run` refuses a field that two carriers of the same group both set, even
when they agree, so argument order never decides a conflict. All options are
validated together before any Docker resource exists; `Run`'s godoc lists the
refused combinations. The generic `testcontainers` options (`WithEnv`,
`WithLogger`, `WithFiles`, any `CustomizeRequestOption`) apply only to the
container of MON `a`; replacing its image, network, entrypoint, command or
internal paths breaks the bootstrap. The rules are in
[configuration composition](../contributing/configuration-composition.md).

For scenario-qualified opt-in daemon waits, see
[Fixture daemon timing](daemon-timing.md). For OSD startup capacity
calibration, see [OSD startup calibration](osd-startup-benchmark.md).

### Reserved bootstrap keys

`WithConfigFile` rejects these settings before starting Docker resources.

| Keys | Fixture setting or constraint |
| --- | --- |
| `fsid`, `mon_host`, `mon_initial_members`, `mon_addr` | Generated MON topology. Select the count with `ClusterConfig.WithMonitorCount`. |
| `public_network`, `cluster_network`, `public_addr`, `cluster_addr`, `public_bind_addr`, `cluster_bind_addr` | Select host mode with `WithHostNetwork`. Configure the address, cluster network or family with `NetworkConfig.WithHostAddress`, `NetworkConfig.WithSeparateClusterNetwork` or `NetworkConfig.WithAddressFamily`. |
| `auth_*`, `keyring`, `key`, `keyfile` | Use `WithAuth` for fixture authentication. |
| Messenger cluster, service and client mode keys (including MON variants), `ms_bind_*` | Use the network or client Messenger policy, Messenger mode or address family. Dual-stack permits [per-daemon address order](#dual-stack-clusters) with `ms_bind_prefer_ipv4`. |
| `osd_pool_default_size`, `osd_pool_default_min_size`, `osd_pool_default_crush_rule` | Use `ClusterConfig.WithPoolDefaults` or `ClusterConfig.WithDefaultCRUSHRoot`. |
| `bluestore_block_size`, `osd_objectstore`, `bluestore_block_path`, `bluestore_block_create` | Use `OSDStorage.WithBlockSize` for size. The fixture owns the storage layout. |
| `log_file`, `log_to_file`, `log_to_stderr`, `err_to_stderr`, `mon_cluster_log_to_file`, `mon_cluster_log_to_stderr` | Daemon logs go to container output. |
| `admin_socket`, `run_dir`, `mon_data`, `osd_data`, `mgr_data`, `mds_data`, `crash_dir` | Fixed container paths. |
| `mds_join_fs`, `mds_cache_memory_limit` | MDS command-line settings. |
| `rgw_frontends`, `rgw_thread_pool_size`, `rgw_exit_timeout_secs`, `rgw_realm`, `rgw_zonegroup`, `rgw_zone`, `rgw_sync_obj_etag_verify`, `rgw_sync_lease_period` | Gateway command-line settings. |

## Service packages

The `rbd`, `cephfs` and `rgw` packages add service resources to the same cluster.
Their options are `ceph.Option` values that `ceph.Run` accepts, so one cluster can
serve RBD, CephFS and S3 clients together:

```golang
const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
cluster, err := ceph.Run(ctx, image,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)),
	rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	cephfs.WithFilesystems(cephfs.Config{Name: "shared"}),
	rgw.WithGateways(rgw.Config{Name: "s3"}),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
filesystems := cephfs.Filesystems(cluster) // owned filesystem descriptors
gateways, err := rgw.Gateways(ctx, cluster) // owned gateway descriptors
if err != nil {
	t.Fatal(err)
}
```

| Option | Creates during `Run` | Add to a running cluster | Details |
| --- | --- | --- | --- |
| `rbd.WithPools(configs...)` | Replicated pools initialized with `rbd pool init` (application `rbd`) | `rbd.InitPool` on a pool from `CreatePool` | [rbd](../../rbd/README.md) |
| `cephfs.WithFilesystems(configs...)` | Filesystems with their pools and MDS daemons | `cephfs.Start` | [cephfs](../../cephfs/README.md) |
| `rgw.WithGateways(configs...)` | Named gateways sharing the cluster's zone, each with a test S3 user unless `SkipUserCreation` is set | `rgw.Start` | [rgw](../../rgw/README.md) |

`Run` creates `WithPools` pools first, then RBD pools, filesystems and gateways.
All names, including the pools a filesystem creates, are validated together.
Filesystems and gateways need OSDs and a manager, so they are rejected with
`ClusterConfig.WithNoInitialOSDs` or `ClusterConfig.WithNoInitialManagers`; RBD pools need OSDs but no
manager. The cluster owns all service containers: `Terminate` removes them, and
[Observer.ServiceContainers](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#Observer.ServiceContainers) lists them.

Each service package also has its own `Run`, which takes every `ceph.Run` option
and adds that service's default when its own option is absent: `rbd.Run` creates
an initialized pool `rbd`, `cephfs.Run` the filesystem `tc-cephfs` with one
active MDS, and `rgw.Run` the default gateway with a test user. Their result is
that package's `Container`, which embeds `*ceph.Container`, so every method on
this page is available on it. A service `Run` rejects bootstrap options that
leave its service without the storage or manager it needs (for example
`ceph.ClusterConfig.WithNoInitialOSDs`); `rbd.Run` accepts `ClusterConfig.WithNoInitialManagers`. For staged
bootstraps, start with `ceph.Run` and add the service later.

## Address families

`NetworkConfig.WithAddressFamily`'s godoc describes each family. The sections
below cover what spans the network options, the configuration file, the
observers and package `fault` on a dual-stack cluster.

`AddressIPv6` and `AddressDualStack` need an engine that creates a dual-stack
bridge and gives its containers a global IPv6 address; without one, `Run`
fails with `ceph.ErrEnvironmentUnavailable`. To learn that before the cluster
starts, use [`ceph/preflight`](../../ceph/preflight/README.md) with
`CapabilityIPv6`, which creates the bridge as `Run` does and applies the MON
bootstrap's address rule in a container on it. `AddressIPv4MappedIPv6` keeps
an IPv4 bridge and does not need it.

### Dual-stack clusters

`AddressDualStack` makes every Messenger bind and advertise both families.
The generated `ceph.conf` sets `ms_bind_ipv4`, `ms_bind_ipv6` and
`ms_bind_prefer_ipv4` to `true` and `public network` to both subnets of the
bridge, such as `172.19.0.0/16,fd62:93fe:2c9e::/64`. Every address vector
then has one entry of each family for each enabled Messenger protocol: v2,
and v1 unless [NetworkConfig.WithMessengerMode](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#NetworkConfig.WithMessengerMode) removes it.

```golang
const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
cluster, err := ceph.Run(ctx, image,
	ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressDualStack)))
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
addresses, err := observer.DaemonAddresses(ctx)
// addresses.Monitors[0].Addrs:
//   v2 [fd62:93fe:2c9e::2]:3300, v1 [fd62:93fe:2c9e::2]:6789,
//   v2 172.19.0.2:3300, v1 172.19.0.2:6789
// addresses.ActiveManager.Addrs:
//   v2 172.19.0.3:6800, v1 172.19.0.3:6801,
//   v2 [fd62:93fe:2c9e::3]:6802, v1 [fd62:93fe:2c9e::3]:6803
```

The MON vectors in the monmap and in `mon_host` list the IPv6 address first;
MGR, OSD and MDS vectors list the IPv4 address first by default. The order is
deliberate. A MGR fills its vector from one scalar address that it picks first, which is
the IPv4 one, and turns its IPv6 entry into the wildcard `[::]` unless its
own MON session runs over IPv6. A client cannot connect to `[::]`, so with an
IPv4-first MON vector `mgr_command` and `ceph tell mgr` time out from any
other container. Listing the MON's IPv6 address first gives the MGR an IPv6
MON session and a concrete IPv6 entry. The upstream fix would be in
`ceph_mgr.cc`, which seeds that scalar address.

The MGR still binds its IPv6 listener to the wildcard, such as `[::]:6800`,
while it advertises its concrete IPv6 address on the same port; the other
daemons bind the concrete address of each family. The wildcard listener
accepts connections to the advertised address, so clients are not affected,
but a test that reads the MGR container's listening sockets sees `[::]`.

`Run`, [AddManager](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#Container.AddManager) and [ManagerContainer.Remove](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#ManagerContainer.Remove) then read
[DaemonAddresses](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#DaemonAddresses) and check that every MON, the active MGR
and every up OSD advertise exactly one concrete IPv4 and one concrete IPv6
address for each protocol. An unspecified, IPv4-mapped or link-local address,
or a missing family, fails the call with `ErrUnsupported` (see
[Error categories](errors.md#the-categories)), naming the daemon and its vector. A
MGR that a caller restarts directly, such as with `Stop` and `Start` on its
container, is not checked; call `DaemonAddresses` after it.

A native client connects to the first entry of each vector it learns. Its own
`ms_bind_*` settings do not change that, and it does not fall back to the
other family: Ceph's `AsyncMessenger::create_connect` takes the first entry of
a supported protocol. Bootstrapped from IPv4 MON addresses, librados still
moves its MON session to the monmap's first, IPv6, entry unless
`mon_host_override` pins it. With the default order, librados and libcephfs
reach MGRs, OSDs and MDSs over IPv4.

To reach a daemon over IPv6, make it list its IPv6 address first with
`ms_bind_prefer_ipv4 = false` in its section of a
[WithConfigFile](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#WithConfigFile) file. `Run` accepts this key only with
`AddressDualStack`.

```ini
# Clients reach mgr.b, osd.1 and the MDS tc-cephfs-1 over IPv6, and the
# other MGRs, OSDs and MDSs over IPv4.
[mgr.b]
ms bind prefer ipv4 = false
[osd.1]
ms bind prefer ipv4 = false
[mds.tc-cephfs-1]
ms bind prefer ipv4 = false
```

In `[global]` the setting makes every MGR, OSD and MDS list IPv6 first. MON
vectors are unaffected, and both orders give concrete addresses of both
families, which the admission check accepts.

The RGW gateway listens on both families (`0.0.0.0:7480` and `[::]:7480`),
and its own librados session follows the vectors like any other client. An
MDS picks its vector directly and has no MGR-like wildcard problem. Each
client session goes to the first entry of the daemon's vector, so with the
sections above MGR, OSD and MDS operations run over IPv4 with one daemon and
over IPv6 with the other, also after a failover.

For a MON, OSD or MGR, add the replacement with `AddMonitor`, `AddOSD` or
`AddManager` and remove the old daemon with its `Remove` method. For an MDS,
stop the old MDS, run `ceph mds fail <old-gid>`, then call
`oldMDS.AddReplacement(ctx)` followed by `oldMDS.RemoveStopped(ctx)`.
The replacement advertises both address families, no vector keeps an
entry of a replaced daemon, and a client that stays connected moves its
sessions to the current daemons. The admission check of
`ManagerContainer.Remove` also reads the vectors of daemons added before it;
`AddMonitor` and `AddOSD` do not run the check, and MDS vectors are not part
of it.

Docker gives the address of a removed or stopped container to a later one.
A replacement can therefore advertise the old IP address of its predecessor
or of another replaced daemon, such as a new MDS on the address of a removed
OSD. An address alone does not identify a daemon; compare the nonce of the
entry, or the GID of a MGR or MDS. MONs always use nonce 0, so a MON is
identified by its name in the monmap.

#### Cutting one family of a path

[fault.ApplyNetworkProfile](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/fault#ApplyNetworkProfile) with a `Peer`, a `PeerPort`
and `Loss: 100` drops every packet that one container sends to one address
and port. On a dual-stack cluster, a `Peer` that is a daemon's IPv6 address
cuts only that family of the path: the same daemon stays reachable over IPv4,
and the container's paths to other daemons are untouched.

```golang
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
addresses, err := observer.DaemonAddresses(ctx)
// osd.1 lists [fd62:93fe:2c9e::4]:6800 first; a native client dials it.
peer := netip.MustParseAddrPort("[fd62:93fe:2c9e::4]:6800")
cut, err := fault.ApplyNetworkProfile(ctx, cluster, client, fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage, Plane: ceph.PublicNetworkPlane,
	Peer: peer.Addr(), PeerPort: peer.Port(), Loss: 100})
// Operations of the client on osd.1 stay pending until cut.Restore(ctx).
```

A native client does not fall back to the other family (see above), so its
operations on that path wait instead of failing over, and they complete after
`Restore` on the same session.

The cut needs the netem helper and `NET_ADMIN`, like every
`ApplyNetworkProfile`. While it holds, the same daemon keeps serving over the
other family and the container's other paths keep working. After `Restore`
the pending operation completes on the same TCP connection.

The native tests `TestDualStackAddressFamily`,
`TestDualStackSeparateClusterNetwork`, `TestDualStackServices`,
`TestDualStackReplacement` and `TestDualStackFamilyCut` in
[`internal/integration`](../../internal/integration/) check these
behaviours natively.

## Limitations and release differences

### Test fixture, not a production cluster

- All daemons run on one Docker engine. CRUSH hosts and racks are logical; they
  test placement rules, not physical failure tolerance.
- Default OSDs use sparse files. Low full ratios exercise Ceph admission
  policy without filling storage. `OSDStorage.WithFilesystemLimit` and
  `MonitorStorage.WithFilesystemLimit` instead prepare isolated tmpfs stores
  that `ExhaustFilesystem` can fill to ENOSPC; they never fill the engine
  disk. See [bounded daemon filesystems](../../ceph/README.md#independently-bounded-daemon-filesystems).
- Kernel RBD mapping and kernel or FUSE CephFS mounts are not part of the module.
  Test data paths with user-space clients (librados, librbd, libcephfs, S3).
- The module prepares and observes server-side conditions. It is not an
  operations SDK and does not wrap data APIs.
- IPv4 is the default. [NetworkConfig.WithAddressFamily](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#NetworkConfig.WithAddressFamily) selects IPv6,
  IPv4-mapped IPv6 or dual-stack on a bridge network; the host network is IPv4 only.

### Fixture defaults that differ from a stock cluster

| Setting | Fixture value | Change with |
| --- | --- | --- |
| `osd_pool_default_size` / `min_size` | `min(2, initial OSDs)` / 1 | `ClusterConfig.WithPoolDefaults` |
| `osd_pool_default_pg_num`, autoscale mode | 8, `off` | `PoolConfig.PGNum`, `Pool.SetPGCount` |
| `mon_allow_pool_size_one` | `true` (replica-1 pools allowed) | config file |
| `mgr_stats_period` | 1 second (faster PG reports) | config file |
| `bluestore_block_size` | 1 GiB sparse file | `OSDStorage.WithBlockSize` |
| `bluestore_cache_size`, autotune | 64 MiB, off | config file `[osd]` |
| `osd_max_object_name_len`, `osd_max_object_namespace_len` | 256, 64 | config file `[osd]` |
| `osd_crush_chooseleaf_type` | 0: the default CRUSH rule places replicas on distinct OSDs, not distinct hosts | a rule the test creates, such as `ceph osd crush rule create-replicated` with a `host` failure domain |
| `auth_allow_insecure_global_id_reclaim` | `false` | not configurable |
| Logging | stderr (container logs), no log files | not configurable |

### Networking

- In bridge mode, MON `a` is the only Ceph daemon with published ports
  (`3300/tcp` and `6789/tcp`, or only `3300/tcp` with `MessengerV2Only` and
  `MessengerV2Secure`), unless `ceph.WithManagerPorts` publishes ports on
  every MGR for MGR modules such as the Dashboard.
  Native RADOS, RBD and CephFS clients must run in a `WithClient` container; a
  host process cannot reach the OSDs. RGW's HTTP endpoint is published and
  reachable from the host (see [rgw](../../rgw/README.md)).
- Host mode needs a Linux engine, or Docker Desktop with host networking enabled,
  and cannot be combined with a separate cluster network or Docker network
  interruption.

### Asynchronous Ceph behaviour

- PG states, pool usage, quotas and health checks are updated asynchronously.
  Poll observations with a deadline rather than asserting immediately.
- `MGR_DOWN` appears only after `mon_mgr_mkfs_grace` (2 minutes) on a new
  cluster, and `SLOW_OPS` after `osd_op_complaint_time` (30 seconds). Lower such
  values with `override.SetConfig` when a test needs them sooner.
- Changed capabilities and revoked identities take effect for new connections;
  existing sessions may keep their tickets.
- After `Pool.SetPlacement` or `Pool.SetPGCount`, `WaitForClean` can pass before
  the new PG set is reported.

### Concurrency with raw commands

Ceph has no compare-and-swap for configuration, flags, CRUSH, pools or auth.
Helpers check identities (FSID, pool IDs, OSD UUIDs, keys) and refuse to
overwrite changes they did not make, but they cannot detect a concurrent raw
write of the same value. Do not change the same state from raw CLI commands while
a helper applies or restores it.

### Ceph releases

- Repository tests select Tentacle 20.2.4 by default and run it on every change.
- Umbrella 21.2.0 and Squid 19.2.5 are supported. A full Periodic run
  covers every runtime category on their role images, and the release matrix
  runs them on PRs and pushes to production and support branches.
  Ordinary development checks use Tentacle (see
  [Supported releases](../contributing/ci.md#supported-releases)).
- Most release-specific behaviour is in the [rbd](../../rbd/README.md),
  [cephfs](../../cephfs/README.md) and [rgw](../../rgw/README.md) packages,
  but two `ceph` operations differ too.
  [`WithAuth`](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#WithAuth)
  accepts only AES keys and ciphers on an image without key type support
  (Squid, and Tentacle before 20.2.4) and refuses another requested key type
  with `ErrUnsupported`. A revoked client
  ([`ClientConfig.Revoke`](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#ClientConfig.Revoke))
  that authenticated before loses its open MON session on Tentacle 20.2.4,
  while Squid 19.2.5 keeps it answering. The open MON session behavior on
  Umbrella 21.2.0 has not been characterized here.
- Squid has no `messenger dump` admin command, so encryption of individual
  connections cannot be inspected there (see
  [NetworkConfig.WithMessengerMode](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#NetworkConfig.WithMessengerMode)).
- RGW multisite starts on Squid 19.2.6 only in a test binary built with the
  `ceph_bug_79803` tag; see
  [Known release issues](known-release-issues.md#a-secondary-zone-cannot-pull-the-realm-on-squid-1926).
- `ClusterFacts.CephVersion` reflects only the first MON's image (essential). Mixing releases across role
  images is not supported.

See [Releases and images](releases-and-images.md) for details.

### Common pitfalls

- A cluster with one OSD needs replica-1 pools to become clean. The default pool
  size already follows `min(2, OSD count)`; `CreatePool` refuses an explicit
  `Replicas: 2` there, and a size-2 pool created through the CLI never becomes
  clean.
- Small `OSDStorage.WithBlockSize` values with initial OSDs can make `Run` time
  out while native mClock startup calibration runs, because the benchmark
  writes to the small file. Select `WithStartupBenchmark(OSDBenchmarkSkip)` for
  such functional fixtures (see
  [OSDStorage.WithBlockSize](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph#OSDStorage.WithBlockSize)).
- A daemon keeps a `WithConfigFile` value even after `override.SetConfig`
  stores and reads back another entry. `Observer.Configuration` reports the
  stored entry; `ceph config show <daemon> <key>` reports the daemon's
  effective value. `mon_allow_pool_delete = false` in a config file blocks
  `Pool.Remove`.
- `t.Context()` is canceled before cleanup functions run. Use a fresh context in
  `t.Cleanup` for `Restore`, `Pool.Remove` and `diagnostics.Collect`.
- Terminate client containers before the cluster: register their cleanup after
  the cluster's.
- Keys copied by `WithClient` and `ConnectionConfig` are the cluster's admin
  credentials.
- `WaitForClean` and other waits are capped by `WithStartupTimeout` even if your
  context allows more time.
