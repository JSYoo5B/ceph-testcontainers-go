# Packet shaping, partitions and messenger faults

These examples use the [common fixture and the helpers](fault-and-condition-reproduction.md#common-fixture) `restoreOnCleanup` and `waitForHealthCheck`.

## Delay or drop the packets of one OSD

`fault.ApplyNetworkProfile` applies the kernel's netem qdisc to the packets a
container sends on one cluster bridge. Ceph does not know about it: sessions
stay up and peers see answers late. It is an opt-in extension: the profile
names a helper image, such as `fault.NetemHelperImage`, which alone runs with
`NET_ADMIN` in the target's network namespace.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
ip, err := client.ContainerIP(ctx)
if err != nil {
	t.Fatal(err)
}
slow, err := fault.ApplyNetworkProfile(ctx, cluster, osds[0], fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        netip.MustParseAddr(ip),
	Delay:       200 * time.Millisecond,
	Jitter:      20 * time.Millisecond,
})
if slow != nil {
	restoreOnCleanup(t, "network profile", slow.Restore) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
status, err := slow.Status(ctx)
if err != nil || !status.Applied {
	t.Fatalf("profile: %+v, %v", status, err)
}
// osd.0's replies to this client are delayed by at least 200 ms; other
// clients and the OSD's peers are not.
```

The same profile selects and shapes in several ways:

| Field | Effect |
| --- | --- |
| `Peer`, `PeerPort`, `Peers` | Only packets to those addresses (and TCP ports) are shaped; up to `fault.MaxNetworkPeers` entries |
| `Loss` | Drops a percentage; `Loss: 100` with a peer cuts one direction of one path |
| `Rate`, `QueueLimit` | Limits the selected packets to a `fault.NetworkRate` from 64 Kbit/s to 10 Gbit/s |
| `Reorder`, `Duplicate`, `Corrupt` | `fault.NetworkPacketFault` percentages; `Reorder` needs a `Delay` |
| `Direction` | `fault.Outbound` (default), `fault.Inbound` (applied at each peer's endpoint) or `fault.BothDirections` |
| `Phase: fault.ConnectionSetup` | Only TCP segments with SYN set: established sessions keep working, new connections fail |

- With `Loss: 100` a request can still arrive while its reply is lost. Read
  the outcome back with another client before treating an operation as
  failed.
- The receiving kernel repairs reordered, duplicated and corrupted segments
  before Ceph sees the bytes. A correct Ceph result proves nothing about the
  fault; compare the receiver's TCP counters from `/proc/net/netstat` and
  `/proc/net/snmp` before and after a bounded window.
- A missing helper image, capability or kernel option is refused before the
  target changes (`fault.ErrNetemImageUnsupported`,
  `fault.ErrNetemPermissionDenied`, `fault.ErrNetemKernelUnsupported`); there is
  no fallback. Host-network clusters are refused.
- The lease ends with the interface: a target that stops, restarts or loses
  the bridge comes back unshaped and `Status` reports `Gone`.

To slow a replication link between two clusters, apply the lease on the
source cluster to a source OSD with `Peer` set to the mirror daemon's address;
see [RBD Mirror](rbd-mirror.md) and [CephFS Mirror](cephfs-mirror.md). RGW zone links have their own
helpers on [RGW Multisite](rgw-multisite.md).

## Cut one network endpoint

`fault.InterruptNetwork` disconnects one container from one cluster bridge
without stopping it. `Restore` reconnects the same addresses, so the address
Ceph advertised stays valid. With a separate cluster network, cutting an OSD's
cluster plane keeps its public listener while replication and heartbeats fail.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)),
	ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
cut, err := fault.InterruptNetwork(ctx, cluster, osds[0], ceph.ClusterNetworkPlane)
if cut != nil {
	restoreOnCleanup(t, "network endpoint", cut.Restore)
}
if err != nil {
	t.Fatal(err)
}
// With three OSDs on separate hosts the MON marks osd.0 down after
// osd_heartbeat_grace, and the OSD exits ("rebind cluster_messenger failed").
if err := waitForHealthCheck(ctx, cluster, "OSD_DOWN"); err != nil {
	t.Fatal(err)
}
if err := cut.Restore(ctx); err != nil {
	t.Fatal(err)
}
if err := osds[0].Start(ctx); err != nil {
	t.Fatal(err)
}
```

- `PublicNetworkPlane` on a `WithClient` container cuts the client off the
  whole cluster; on two MONs of a five-MON cluster the other three keep
  quorum. With a single bridge both planes select the same endpoint.
- `Restore` does not restart an OSD that exited, and an interrupted MON cannot
  `Start` until `Restore` reattaches it.
- Docker publishes the container's ports again on `Restore`, so a random host
  port can change: resolve mapped ports again afterwards.
- Bridge mode only. `Terminate` restores owned interruptions; restore a
  caller-owned container's endpoint before removing it.

## Partition logical zones of one cluster

`ceph.WithZoneConfig` places a cluster's daemons and clients in logical
availability zones behind a routed boundary that the fixture owns, and
`fault.ApplyZoneProfile` delays, rate-limits or cuts what one zone's router
forwards on one plane. Paths within a zone keep working.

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
client, err := testcontainers.Run(ctx, cephImage, cluster.WithClient(), cluster.WithZone("a"), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "regional", Replicas: 2, MinSize: 1, FailureDomain: "zone",
}); err != nil {
	t.Fatal(err)
}
for _, zone := range []string{"a", "b"} {
	lease, err := fault.ApplyZoneProfile(ctx, cluster, zone, fault.NetworkProfile{
		HelperImage: fault.NetemHelperImage, Plane: ceph.PublicNetworkPlane, Loss: 100,
	})
	if lease != nil {
		restoreOnCleanup(t, "zone "+zone, lease.Restore)
	}
	if err != nil {
		t.Fatal(err)
	}
}
// The zones are partitioned on the public plane. With two OSD hosts in the
// quorum zone and size 2/min_size 1, zone b's OSD is marked down after about
// osd_heartbeat_grace and zone a keeps acknowledging writes.
```

Each packet is shaped once, by the router of the zone it leaves, so a profile
per zone covers each direction once. `ApplyZoneProfile` refuses to shape while
any container on a configured plane belongs to no zone. The
[regional zones guide](../guides/regional-zones.md)
describes the topology, membership rules and the expected Ceph behaviour.

## Make a daemon drop or delay messages

Ceph's messenger fault options, set with `override.SetConfig`, make a daemon
drop or delay messages from one kind of peer. The daemon stays up and keeps
talking to the MON. They need no privileges and work on host networking.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
// osd.1 drops client messages but keeps talking to its peers.
hold, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{
	Section: fmt.Sprintf("osd.%d", osds[1].ID),
	Name:    "ms_blackhole_client",
	Value:   "true",
})
restoreOnCleanup(t, "ms_blackhole_client", hold.Restore)
if err != nil {
	t.Fatal(err)
}
// Operations whose acting primary is osd.1 time out in the client.
```

| Option | Effect |
| --- | --- |
| `ms_blackhole_client`, `_osd`, `_mon`, `_mds`, `_mgr` | The daemon discards messages to and from that kind of peer; the connection stays open |
| `ms_inject_delay_type`, `ms_inject_delay_probability`, `ms_inject_delay_max` | Delays messages from the listed peer kinds by up to the given seconds |
| `osd_debug_inject_dispatch_delay_duration`, `osd_debug_inject_dispatch_delay_probability` | Delays each operation inside the OSD, so it runs a write after its client gave up |

- `Section` selects all daemons of a kind (`osd`) or one daemon (`osd.1`). On
  one OSD only operations whose acting primary is that OSD are affected; find
  it with `ceph osd map` or aim it with `Pool.OverridePGPrimary`.
- `ms_blackhole_client` on the active MDS makes it ignore clients while it
  keeps sending beacons, so no failover happens.
- Never set `ms_blackhole_client` on MONs (`mon`, `mon.<name>` or `global`):
  the fixture's CLI is a client, so nothing can undo it. Avoid it on MGRs, and
  do not set `ms_blackhole_*` in the `client` section, which the fixture's CLI
  reads.
- `SetConfig` verifies the stored entry, not its effect. Open a new client
  connection for each fault phase.

The
[fault injection guide](../guides/fault-injection.md#dropping-or-delaying-messages)
explains the dispatch delay timing and how to tell a run write from a
discarded one.
