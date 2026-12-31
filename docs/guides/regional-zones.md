# Regional zones

A regional cluster is one Ceph cluster whose daemons and clients sit in
logical availability zones on one Docker engine, with a boundary between the
zones that a test can delay or cut. It is for testing a service that uses
Ceph across zones: which replica a client reads, which gateway its routing
policy picks, what it does when the cross-zone path is slow or gone. It is
opt-in; a cluster without `WithZoneConfig` has no zones and no boundary.

```golang
const image = "quay.io/ceph/ceph:v20.2.6"
zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(fault.NetemHelperImage)
layout := ceph.ClusterConfig{}.WithInitialOSDs(
	ceph.OSDConfig{Zone: "a", Host: "a-0"}, ceph.OSDConfig{Zone: "a", Host: "a-1"},
	ceph.OSDConfig{Zone: "b", Host: "b-0"},
).WithPoolDefaults(2, 1)
cluster, err := ceph.Run(ctx, image, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(layout),
	ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
client, err := testcontainers.Run(ctx, image, cluster.WithClient(), cluster.WithZone("a"), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "regional", Replicas: 2, MinSize: 1, FailureDomain: "zone"})
if err != nil {
	t.Fatal(err)
}
lease, err := fault.ApplyZoneProfile(ctx, cluster, "a", fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage, Plane: ceph.PublicNetworkPlane, Delay: 20 * time.Millisecond})
if lease != nil {
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := lease.Restore(cleanup); err != nil {
			t.Errorf("restore zone profile: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
// Exercise the SUT against pool while the profile is held.
```

## Topology

- **Zones.** `ZoneConfig.WithZones` declares two or more zones. Each groups
  endpoints on the cluster's bridges. OSDs in that zone also use a CRUSH
  bucket of type `zone` below their root.
- **Membership.** Every container on the cluster's bridges belongs to one
  zone. MONs and MGRs default to
  `WithQuorumZone`. The separate control CLI, built-in client and services
  without a placement override use that default. A CLI sharing mon.a follows mon.a.
  Each OSD is in its
  `OSDConfig.Zone`, which a regional cluster requires for every OSD, initial or
  added. A caller's `WithClient` or `ClientConfig.WithIdentity` container
  needs `Container.WithZone`; without it post-start enrollment fails. Terminate the
  live container returned with the error. Pass
  `Container.WithZone` to `rgw.Start` or another service start to place a
  service daemon in another zone.
- **CRUSH to network.** An OSD's CRUSH location is
  `root=<root> zone=<zone> [rack=<rack>] host=<host>`, and its container is a
  member of the network zone of the same name. A pool with
  `FailureDomain: "zone"` puts each replica in a distinct zone. A client's
  own `crush_location` (for example `zone=a` for replica reads) is the
  client's setting; the fixture places its container, not its Ceph
  configuration. A replica serves a read of an object only once a later
  write to the same PG has told it that the object's last write is committed
  on every replica. Until then it answers `EAGAIN` and the client reads from
  the primary, however long the PG stays idle. A test that attributes a
  replica read writes another object of that PG after its data and before
  the read (`TestRBDZoneLocality`).
- **Addresses.** The cluster keeps its public bridge, and its replication
  bridge with `NetworkConfig.WithSeparateClusterNetwork`. Every zone shares
  each bridge's subnet, so `public_network` and `cluster_network` are
  unchanged and every daemon advertises the address of its container on the
  bridge, which any member can route to.
- **Boundary.** Run starts one router per zone from the helper image, first on
  a run-owned management bridge and then attached to every plane, with
  forwarding on and ICMP redirects off. On every start of a member, a route
  agent with `NET_ADMIN` joins the member's network namespace and installs a
  /32 route to every address of every member of another zone through the
  member's own zone's router; each other member gets a route to the new
  member through its own router. A cross-zone packet therefore crosses
  exactly one router, the one of the zone it leaves, on the plane it travels;
  within a zone packets go directly. Before a member stops or is removed, the
  other members' routes to it and its agent are removed. The daemon images
  stay unchanged.
- **Route ownership.** The boundary's routes carry routing protocol 157, and
  the boundary owns a route by its destination, gateway, device and that
  protocol. It never replaces or shadows another /32 route: enrollment fails
  when a member already has a route of its own to an address the boundary
  needs to route, and leaves the routes members have within their zone alone.
  It removes only a route that still matches its record, so a route that the
  caller replaced or removed in the meantime stays as the caller left it.
  Cleanup of a surviving namespace requires a successful route-table read
  confirming that no boundary-protocol routes remain. A failed read or a
  residual route keeps that verification pending for the next cleanup attempt.
- **Partial enrollment.** A member is a member only once its agent, its own
  routes and the other members' routes to it are in place. Until then it is
  listed in `Unzoned`, and a retried start of the same container (for example
  `Start` after the cause of the failure is removed) completes the enrollment
  with what is already installed.
- **Observation.** `Container.Zones` returns the zones with their routers and
  members (name, container, address on each plane), recorded route intents, the
  containers on the bridges without a zone (`Unzoned`), and Ceph's
  down-reporter policy. Check a route lookup in the member's namespace or
  probe traffic to verify the effective path.

## Faults at the boundary

`fault.ApplyZoneProfile(ctx, cluster, zone, profile)` applies a netem profile
to what the zone's router sends on `profile.Plane`: the packets that leave the
zone on that plane, and only those. To delay both directions of a path, apply
a profile to each zone; each packet is shaped once, by the router of the zone
it leaves, so 20 ms on each side adds about 40 ms to a round trip. A `Loss` of
100 on every zone and plane partitions the zones. `Peer` or `Peers` limit the
profile to some destinations, for example one client's packets to one remote
OSD. The lease and its restoration are those of `ApplyNetworkProfile`, and
Terminate restores a held lease before it releases the boundary.

`ApplyZoneProfile` refuses to shape while any container on the bridge of any
configured plane, not only the plane it shapes, is neither a router nor a
completely enrolled member: such a container reaches every zone directly, or
through the routes a partial enrollment lacks. With a separate cluster
network, an unzoned container attached only to the cluster bridge therefore
also blocks shaping the public plane; `ZoneLayout.Unzoned` lists the
containers to look for. A running member whose bridge address or Docker
endpoint changed after enrollment also blocks shaping. Stop and start the
member through its fixture lifecycle to enroll its current attachments and
install the corresponding routes. A path within a zone is not at the boundary; use
`fault.ApplyNetworkProfile` with a `Peer` on the member's own endpoint for it.

## Distributed control daemons and whole-zone faults

Declare bare MON and MGR names independently. The lists also apply to later
`AddMonitor` and `AddManager` calls and to restarts. Names may share a zone
and a zone need not contain an OSD. A duplicate within one list, an invalid
name or an undeclared zone fails before startup. Neither leadership nor
failover moves an identity. Only OSD placement changes CRUSH.

```golang
zones := ceph.ZoneConfig{}.WithZones("a", "b", "c").WithQuorumZone("a").
    WithHelperImage(fault.NetemHelperImage).
    WithMonitorZones(ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "c", Zone: "c"}).
    WithManagerZones(ceph.DaemonZone{Name: "b", Zone: "b"})
layout := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).
    WithInitialOSDs(ceph.OSDConfig{Zone: "a", Host: "host-a"},
        ceph.OSDConfig{Zone: "b", Host: "host-b"}, ceph.OSDConfig{Zone: "c", Host: "host-c"}).
    WithPoolDefaults(3, 2)
cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.6", ceph.WithZoneConfig(zones),
    ceph.WithClusterConfig(layout), ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
    t.Fatal(err)
}
lease, err := fault.IsolateZone(ctx, cluster, "a")
if lease != nil {
    t.Cleanup(func() {
        cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
        defer cancel()
        if err := lease.Restore(cleanup); err != nil {
            t.Error(err)
        }
    })
}
if err != nil {
    t.Fatal(err)
}
// Exercise the SUT from b or c before cleanup.
```

Read `cluster.Zones(ctx)` before injection. It queries reporter settings
through the CLI, which may become unavailable. `QuorumZone` is the configured
default. Match the names after `mon.` and `mgr.` in the snapshot to
`quorum_names` from `ceph status -f json` and to `active_name` and `standbys`
from `ceph mgr dump -f json` on an enrolled client on the surviving side.

- `IsolateZone` cuts public and separate cluster paths in both directions
  including clients. The target router drops outbound traffic. Other routers
  drop only packets to target addresses. Use a netem-capable zone helper.
  The selected zone needs one to `fault.MaxNetworkPeers` enrolled members.
  Incomplete enrollment blocks injection.
- `PauseZone` freezes running resident daemons and resumes the same processes.
  `CrashZone` sends SIGKILL and restarts the same containers with retained
  storage and renewed routing. Docker can reuse a stopped MON's address.
  Restore requests the recorded monmap address and fails if it is occupied.
  Release the competing endpoint and retry the same lease. The other killed
  daemons stay stopped until every killed MON of the zone is recovered, so
  that none of them can take a MON's address. Recovery uses
  Docker without waiting for a responsive CLI or quorum.
  This models process loss on one engine.
  It cannot reproduce power or disk loss. Volatile daemon state can be lost.
  Both include MON, MGR, OSD, MDS and RGW, including a MON sharing the CLI.
  Stopped or paused daemons, clients, helpers and remote endpoints are excluded.
- Membership is a snapshot. Keep containers, bridge attachments and routes
  stable until restoration. A separate replication bridge between clusters
  bypasses these local routers. Matching zone names do not link clusters.
  A conflict or cancellation can leave a partial lease. Restore it with a
  fresh context and retry on error. Termination cleans up outstanding faults.
  Wait for quorum, manager registration and pool recovery separately.

On Linux IPv4 bridges with the official 20.2.5 essential, client,
cephfs and rgw roles and the netem helper, run
`go test -count=1 -timeout=45m -v ./internal/integration -run '^TestRegional(Zone(Topology|Failover|LeaseOwnership|MonitorAddress|MonitorStartFailure|Services)|InitialServices|PartialServices)$'`.
The concentrated topology is the control. Failover checks effective routes,
one- and two-direction RTT changes, majority quorum, manager takeover,
fresh RADOS sessions and retained data through isolation, pause and crash.
The services case places MDS and RGW beside an external client in an OSD-free zone.

## Initial service placement

Use the same zone group with the initial filesystem and gateway options.

```go
zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").
    WithHelperImage(fault.NetemHelperImage).
    WithMDSZones(ceph.DaemonZone{Name: "tc-cephfs-1", Zone: "b"}).
    WithGatewayZones(ceph.DaemonZone{Name: "edge", Zone: "b"})
cluster, err := ceph.Run(ctx, image, ceph.WithZoneConfig(zones),
    ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(ceph.OSDConfig{Zone: "a"}).WithPoolDefaults(1, 1)),
    cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1, StandbyReplay: true}),
    rgw.WithGateways(rgw.Config{}, rgw.Config{Name: "edge"}))
```

The first MDS of tc-cephfs is `a`. Other IDs use the filesystem name,
a dash and the zero-based launch index across active and standby counts.
Both `a` and the unnamed gateway (`default`) use the quorum zone here.
A change of rank or replay state leaves the daemon in place.
`rgw.Config.Zone` selects an RGW realm zone independently.
Run rejects duplicate placements, undeclared zones and names absent from
the initial services, including a filesystem with `NoInitialMDS`.
For staged starts pass `cluster.WithZone` directly to Start.

## Replication and site faults

Start each cluster independently. The same zone names can be reused in both
clusters. Either cluster can omit `WithZoneConfig`. Use the existing
[RBD](rbd-mirror.md), [CephFS](cephfs-mirror.md) or [RGW](rgw-multisite.md)
fixture with those clusters. No site or link declaration is needed to copy
data, even for two clusters in the same region.

Setup clients and mirror daemons default to their home quorum zone. The RBD
receiver lives at the destination and joins the source public bridge.
The CephFS daemon and its validating managers live at the source and join
the destination public bridge. The extra interface enters the other
cluster through **its** quorum zone. Look up the same container ID in each
layout. The attachment name starts with `peer.` on the other bridge and
has its own address and routes. That attachment gives no process ownership.
The private RGW HTTP bridge is separate from both clusters' AZs. Each
gateway keeps its own cluster placement. Continue to place application
clients explicitly with `WithZone`.

For example, put a primary and a co-located mirror in one site. A remote RBD
receiver pulls from that primary. A CephFS mirror pushes to the same backup
cluster. Select only the remote paths.

```golang
local := fault.Site{primary, nearby}
link := fault.SiteLink{
    From: local, To: fault.Site{backup},
    Paths: []fault.ReplicationPath{
        {Home: backup, Peer: primary, Daemon: receiver},
        {Home: primary, Peer: backup, Daemon: fsDaemon},
    },
}
cut, err := fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{
    HelperImage: fault.NetemHelperImage, Direction: fault.BothDirections, Loss: 100,
})
```

Restore a non-nil lease even on error. Use a fresh bounded context and retry
incomplete restoration. `Outbound` selects packets from From to To, including
replies to a pull. `Inbound` selects the reverse. Each selected mirror
interface exchanges packets with the peer cluster's resident daemons.
For RGW add the path from `fixture.ZonePath(ctx, firstZone, secondZone)`;
this selects all packets between those gateways on the HTTP bridge.
Each sending interface has one independent rate budget shared by its
selected destinations, subject to `MaxNetworkPeers`. Inspect the lease's
`Profiles` and their `Status` for filters, kernel settings and drops.
An AZ profile on a router adds its own delay when traffic also crosses
that boundary. Restore the link and router independently. Keep endpoints
stable. Restore before adding a daemon, interrupting a peer or restarting
a container, then apply again with the new selection.

For process loss use `fault.PauseSite(ctx, local)` to freeze both clusters
or `fault.CrashSite(ctx, local)` to kill their daemons. This includes
every AZ, the nearby receiver and any MON sharing the CLI. External clients,
routers and the remote receiver keep running. If a resident is already
stopped or paused, `PauseSite` may have frozen earlier clusters. For the
same condition, `CrashSite` refuses the entire selection before the first
kill and returns a nil lease. A failure during dispatch can still leave a
partial crash. Restore every returned lease, including on error.
Recovery resumes or starts the original containers. After a crash, all selected monitors recover before
dynamically addressed daemons can claim their bridge addresses. Check quorum,
PGs, service readiness and native replication progress separately. Read the
last confirmed checkpoint at the backup during the outage, then write a
new checkpoint and compare destination bytes after recovery. No failover,
routing change or recovery point is guaranteed. Terminate cross-cluster
fixtures before their clusters. All sites share the Docker engine.

## Expected Ceph behavior

With concentrated monitors, cutting their zone off leaves other zones
without a reachable MON for authentication. With distributed monitors,
quorum depends on the connected voting majority. A minority MON can be
reachable while new quorum-dependent requests still time out. Marking an OSD
down through failure reports requires reports from `mon_osd_min_down_reporters`
distinct `mon_osd_reporter_subtree_level` buckets (2 and host by default).
A MON can also mark an OSD down after `mon_osd_report_timeout` without a
beacon, even with fewer reporting hosts. `ZoneLayout.DownReporters`, `ReporterSubtree` and
`Zone.ReporterSubtrees` report the three values. With two OSD hosts in the
quorum zone, one in the other and size 2/min_size 1, a cut marks the far OSD
down after about `osd_heartbeat_grace` and the quorum zone keeps acknowledging
writes.

## Teardown and failures

Every router, agent and the management bridge carry the cluster's owner label
and `org.testcontainers.ceph.zone.boundary`. Every route is recorded before it
is installed, so a failed or uncertain installation is still removed.
Terminate, after the fault registry and before any daemon, removes the
recorded routes, checks that no route with the boundary's protocol is left,
leaves the caller's routes, removes the agents, the routers and the management
bridge, and checks that no container or network with the boundary's label is
left. A step that fails keeps what it could not release for a retried
Terminate. A Run that fails while the boundary starts returns the partial
cluster, whose Terminate releases what was created.

## Stretch mode

Use `WithStretchMode("c")` to make MON c the tiebreaker. The argument is a
MON name. Its zone follows the same placement rules as any other MON.
This example keeps the control CLI and both managers in the tiebreaker
zone so that either data site can go away.

```golang
zones := ceph.ZoneConfig{}.WithZones("a", "b", "c").WithQuorumZone("c").
    WithHelperImage(fault.NetemHelperImage).
    WithMonitorZones(ceph.DaemonZone{Name: "a", Zone: "a"}, ceph.DaemonZone{Name: "b", Zone: "b"}).
    WithStretchMode("c")
layout := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
    ceph.OSDConfig{Zone: "a", Host: "a-0"}, ceph.OSDConfig{Zone: "a", Host: "a-1"},
    ceph.OSDConfig{Zone: "b", Host: "b-0"}, ceph.OSDConfig{Zone: "b", Host: "b-1"},
)
cluster, err := ceph.Run(ctx, image, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(layout))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
    t.Fatal(err)
}
```

A [fixture file](cluster.md#fixture-configuration-files) selects the same mode with `StretchMode` in its `ZoneConfig`.
The value is again a MON name, here `c` in the zone `witness`.

```yaml
ZoneConfig:
  Zones: [east, west, witness]
  QuorumZone: witness
  MonitorZones: [{Name: a, Zone: east}, {Name: b, Zone: west}, {Name: c, Zone: witness}]
  StretchMode: c
```

Each data zone needs a MON and at least two OSD hosts under the cluster
root. The larger site's OSD count can exceed the smaller site's by at most
10% because the initial OSDs have equal weight. The third zone holds only
the tiebreaker among MONs and no OSDs. Start at least one MGR. Keep equal
MON counts in the data sites so that losing either leaves a majority.
If the quorum zone is a data site, losing it also cuts off the control CLI.
Recovery needs manager statistics. The tested layout keeps both MGRs in c.

`Run` waits for `.mgr` and clean PGs, installs the shared `tc-stretch` rule,
sets connectivity elections and MON locations, then enables stretch mode.
It checks the stretch flags and waits separately for clean PGs before
returning. When the active MGR runs with `mgr_pool=false`, as in a
[`ceph_bug_55304`](bug-compatibility.md#ceph_bug_55304) build, `Run` skips
the wait for `.mgr` and enables the mode without any pool. The final PG wait
then covers the pools you declare. Without this option, ordinary zone placement and startup waits
are unchanged.

Create replicated pools while healthy. Omit the policy or use four replicas,
`MinSize: 2` and `FailureDomain: "host"`. The rule chooses two hosts per
zone. Conflicting defaults, a different root, a device class and EC pools
are refused with `ErrInvalidRequest`. Use `Pool.Status` for the live minimum.

| Stage | Degraded | Recovering | min_size |
| --- | --- | --- | --- |
| Healthy | false | false | 2 |
| One data site lost | true | false | 1 |
| Site returning | true | true | 1 |
| Healthy again | false | false | 2 |

Read `Observer.StretchModeStatus` for the flags, enabled state and
tiebreaker. After `fault.IsolateZone` or `fault.CrashZone`, I/O can stall
until Ceph detects the loss. Call `WaitForStretchDegraded` before writing
from a client in the surviving zone. Restore the lease and poll the status
for recovery. Call `WaitForStretchHealthy` and then `WaitForClean` before
readback or another outage. The flags can clear while PGs are still
peering. Both stretch waits use the earlier of the context deadline and
the startup timeout and refuse disabled mode with `ErrInvalidRequest`.

### Changes after startup

Wait for both healthy stretch mode and clean PGs after each change.
The fixture returns `ErrInvalidRequest` for the stretch restrictions below
before changing membership, registering an OSD or creating a pool.

| Operation | How to use it in stretch mode |
| --- | --- |
| Add a MON | Include its name and data zone in `WithMonitorZones` at startup. For example, add `ceph.DaemonZone{Name: "d", Zone: "a"}` to the list above before calling `cluster.AddMonitor(ctx, "d")`. The first join carries the location. An undeclared name or the tiebreaker's zone is refused. |
| Replace a data MON | Start with `ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume())`. `MonitorContainer.Replace` keeps the name, address, store and zone and waits for quorum. |
| Remove a MON | Add its successor in the same zone first. `MonitorContainer.Remove` refuses the tiebreaker and the last MON of a data zone before stopping either. |
| Add an OSD | Give `AddOSD` a placement in a data zone. Missing, unknown and tiebreaker zones are refused. Keep the tiebreaker available during registration. |
| Create a pool | Use the replicated policy above. `CreatePool` refuses creation while degraded or recovering. On Squid and Tentacle a pool created natively during degradation can stay at size 2 after recovery. |
| Remove a pool | `Pool.Remove` checks the name and native ID of the fixture-created pool. It keeps the shared rule and refuses other pools on it, including `.mgr`. |

If `CreatePool` returns a handle with an error before the native ID is
known, use that handle or its copy for cleanup. A fresh lookup cannot
claim a pending creation. Keep the name reserved until cleanup finishes.
If deletion succeeds but its reply or the permission restoration fails,
retry `Remove` on the same handle to finish cleanup.

Adding d before removing a leaves four MONs. Losing site a at that point
leaves only two votes. Remove a before testing the outage so that b and c
can still form a majority.

On Quincy before 17.2.6, do not test a site outage after removing a MON.
These releases apply the removal to the MONs' connection scores again each
time the monmap changes, and the loss and the return of a site both change it.
The MONs can then disagree about the best leader and hold elections without
end. The cluster stops answering and `WaitForStretchHealthy` ends at its
deadline. The outcome differs from run to run. Test the outage on a cluster
that has not removed a MON, or use 17.2.6 or later.

A single new OSD can trigger `STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE` even
with healthy stretch flags and clean PGs. Add a matching OSD on a new host
in the other data zone to balance the weights and clear the warning.
Squid before 19.2.7 and Tentacle before 20.2.2 name this warning
`UNEVEN_WEIGHTS_STRETCH_MODE`.
The first session of new OSDs was observed at the tiebreaker on all three
releases. Registration without it was not tested.

Keep the shared pool policy intact. `Pool.SetReplication` expects a simple
placement rule and `Pool.SetPlacement` can move a pool off the shared rule.
Changing those policies, replacing the tiebreaker, disabling or re-enabling
stretch mode and adding more data sites are outside this scenario.

## Limits of one Docker engine

- The zones share one kernel, CPU pool, disk and each bridge's subnet. They
  are not independent failure domains: a slow disk or a busy CPU affects every
  zone.
- The only controlled difference between the zones is the boundary. Without a
  profile, a cross-zone round trip is one router hop longer (about 0.04 ms on
  a Linux amd64 host) and otherwise the same as a same-zone one.
- OSDs carry their zone in CRUSH. Stretch mode also records MON locations
  in the monmap. MGR and service locations are fixture assignments.
- The topology needs IPv4 bridge networking. Host networking, IPv6 and
  dual-stack planes are refused.
- A container that joins the bridges outside the fixture (for example with
  `docker network connect`) bypasses the boundary. `ZoneLayout.Unzoned` lists
  it and `ApplyZoneProfile` refuses to shape while it is there.
- Before installing routes, enrollment retires records for removed or
  stopped containers, previous starts and changed network attachments.
  This cleanup also runs when Docker has not reused any address.
