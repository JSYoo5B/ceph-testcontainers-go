# Packet shaping, partitions and messenger faults

These examples use the [common fixture and the helpers](fault-and-condition-reproduction.md#common-fixture) `restoreOnCleanup` and `waitForHealthCheck`.

## Delay or drop the packets of one OSD

`fault.ApplyNetworkProfile` shapes packets below Ceph, so sessions stay up and peers
see answers late or not at all. It needs a helper image, such as
`fault.NetemHelperImage`, and works in bridge mode only.

1. Choose the OSD that serves the SUT's object
   ([how to find it](../guides/fault-injection.md#choosing-the-osd-that-serves-an-object))
   and an object that another OSD serves, as a control.
2. Get the address of the SUT's container with `client.ContainerIP(ctx)`. Without a
   peer address, the profile also delays the OSD's answers to other clients and to
   its peers.
3. Apply a profile with that `Peer` and a `Delay` of 200 ms, as in
   [Delaying packets below Ceph](../guides/fault-injection.md#delaying-packets-below-ceph).
   Register `Restore` with `restoreOnCleanup` and check that `Status` reports
   `Applied`.
4. Read both objects from the SUT. The first read takes at least 200 ms longer. The
   control read does not.
5. Call `Restore` and check that the first read is fast again.

Other fields of the same profile reproduce other network conditions:

| The SUT should meet | Fields | Explained in |
| --- | --- | --- |
| One direction of one path that is cut | `Peer` with `Loss: 100` | [Selected peers](../guides/fault-injection.md#selected-peers) |
| Late or lost requests instead of answers | `Direction` | [Direction and phase](../guides/fault-injection.md#direction-and-phase) |
| Old connections that work while new ones fail | `Phase: fault.ConnectionSetup` with `Loss: 100` | [Direction and phase](../guides/fault-injection.md#direction-and-phase) |
| A slow link | `Rate`, `QueueLimit` | [Bandwidth limits](../guides/fault-injection.md#bandwidth-limits) |
| Reordered, duplicated or corrupted packets | `Reorder`, `Duplicate`, `Corrupt` | [Packet faults](../guides/fault-injection.md#packet-faults) |

To slow a replication link between two clusters, apply the lease on the
source cluster to a source OSD with `Peer` set to the mirror daemon's address;
see [RBD Mirror](rbd-mirror.md) and [CephFS Mirror](cephfs-mirror.md). RGW zone links have their own
helpers on [RGW Multisite](rgw-multisite.md).

## Cut one network endpoint

With a separate cluster network, a cut of an OSD's cluster plane keeps its public
listener while replication and heartbeats fail. The SUT still reaches the OSD until
its peers report it down.

1. Start three OSDs. With two, one reporter is not enough and the OSD stays up.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)),
	ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
```

2. Take `osds` from `cluster.OSDs(ctx)` and cut the `ceph.ClusterNetworkPlane` of
   `osds[0]` with `fault.InterruptNetwork`, as in
   [Interrupting a network endpoint](../guides/fault-injection.md#interrupting-a-network-endpoint).
   That section also lists the other endpoints worth cutting and the traps of
   `Restore`. Register `cut.Restore` with `restoreOnCleanup`.
3. Wait until the cluster notices, and run the SUT against the remaining OSDs.
4. Reattach the endpoint and start the OSD again, because it exited:

```go
// cut is the handle of step 2.
if err := waitForHealthCheck(ctx, cluster, "OSD_DOWN"); err != nil {
	t.Fatal(err)
}
// ... check the SUT ...
if err := cut.Restore(ctx); err != nil {
	t.Fatal(err)
}
if err := osds[0].Start(ctx); err != nil {
	t.Fatal(err)
}
```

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

1. Choose the daemon. For an OSD, only operations whose acting primary is that OSD
   are affected. Find it with `ceph osd map` or aim it with
   [`Pool.OverridePGPrimary`](fault-osd.md#aim-a-fault-at-the-osd-that-serves-a-pg).
2. Set the option in the section of that daemon, such as `osd.1`, and register
   `hold.Restore` with `restoreOnCleanup`. Read the
   [warnings](../guides/fault-injection.md#warnings) first: one of these options on a
   MON cannot be undone.
3. Open a new client connection and run the SUT. With `ms_blackhole_client`, its
   operations on that OSD end with the client's own timeout, and operations on other
   OSDs succeed. `SetConfig` verifies only the stored entry, so this check is the
   evidence of the fault.
4. Call `hold.Restore`, open another connection and check that the operations succeed.

| The SUT should meet | Set as in |
| --- | --- |
| A daemon that ignores it, or answers that arrive late | [Dropping or delaying messages](../guides/fault-injection.md#dropping-or-delaying-messages) |
| A write that runs after the client gave up | [Delaying operations inside an OSD](../guides/fault-injection.md#delaying-operations-inside-an-osd) |
| An active MDS that ignores clients without a failover | [An MDS that ignores clients](../guides/fault-injection.md#an-mds-that-ignores-clients) |
