# RGW multisite

Import `github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite` to build an RGW
multisite realm across independent disposable clusters, so that a test can
check how its S3 application behaves with replication: objects written in one
zone appearing in another, a zone outage, a planned metadata master failover,
selective sync with sync policies. Ordinary gateway use (users, tenants,
quotas) stays in [`rgw`](rgw.md), accounts in
[`rgw/account`](rgw-account.md) and placement in
[`rgw/placement`](rgw-placement.md). See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start fresh clusters** with `ceph.Run`, without gateways or RGW
   configuration, all in the same network mode.
2. **Build the realm** with `multisite.Run(ctx, img,
   multisite.WithConfig(cfg))` for two zones (`Source` is the metadata master;
   both accept writes) or `multisite.WithTopologyConfig(topology)` for more zones and
   zonegroups. `img` is the gateway image; see
   [Gateway and administration images](#gateway-and-administration-images).
   `AddZone`, `AddZonegroup` and `RemoveZone`
   [change the topology](#changing-the-topology) later, and `ReplaceGateway`
   [replaces one zone's gateway](#replacing-a-gateway).
3. **Wait for the test user's metadata on each secondary** before handing
   its endpoint and credentials to a SUT that sends signed requests. `Run`
   creates the user on the master and exposes its keys on the gateways. Call
   `WaitSyncReady(ctx, secondaryZone)` with no source arguments to wait for
   metadata to catch up. Every fixture command requires python3 in the setup image. With curl,
   this compares metadata shard progress with the master without contacting
   data peers. Only a missing curl selects combined sync status, which can be delayed
   by an unavailable data peer. Use `SyncStatus` to inspect data streams.
4. **Hand the endpoints to the SUT**: each `Zone`'s `rgw.Gateway`
   (`Source`, `Destination`, `Zones()`) gives `S3Endpoint`, `Region` and the
   test user's `AccessKey` / `SecretKey`. Create users through the master.
5. **Shape replication** when the scenario needs it: `CreateSyncGroup`, then
   `SyncGroup.CreateFlow` / `CreatePipe` / `SetStatus` and `SyncGroup.Apply`
   for zonegroup policy; `InterruptZoneLink` and `ApplyZoneLinkProfile` cut or
   slow the link between zones; `PullPeriod(ctx, zone, fromZone)`
   carries a planned master change.
6. **Observe and verify**: `WaitSyncReady` (metadata and data catch-up),
   `SyncGroup.WaitBucketPolicyReady`, `SyncGroup.WaitBucketSyncReady`, then read
   the objects through the other zone's endpoint. `WatchSync` and
   `SyncGroup.WatchBucketSync` report lag and catch-up while a fault runs;
   `SyncGroup.WatchBucketPolicy` reports the stages of one policy import.
   [`rgw/expect`](rgw-expect.md) evaluates one zone's captured
   `SyncStatus` against a stated direction: caught up with, or behind, one
   source. `ZoneAdmin` runs `radosgw-admin` in any zone.
7. **Clean up**: terminate the fixture before the clusters; a non-nil
   `*Fixture` returned with an error must still be terminated.

```go
const image = "quay.io/ceph/ceph:v20.2.6"
ms, err := multisite.Run(ctx, image, multisite.WithConfig(multisite.Config{
	Source: source, Destination: destination,
	SourceZone: "east", DestinationZone: "west",
}))
if ms != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := ms.Terminate(ctx); err != nil {
			t.Error(err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
if _, err := ms.WaitSyncReady(ctx, "west"); err != nil {
	t.Fatal(err)
}
westEndpoint, err := ms.Destination.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Configure the SUT with westEndpoint and ms.Destination's region and keys.
```

After creating a bucket, wait for metadata again in every zone before writing
objects into it. To verify object replication, read and compare the bytes
through the destination endpoint.

## Watching sync

To see a zone fall behind and catch up while a fault runs,
`ms.WatchSync(ctx, cfg, "west", "east")` polls the same observation as
`SyncStatus`, and `group.WatchBucketSync(ctx, cfg, "pipe", "east", "west")`
the same as `BucketSyncStatus`. Each sends changes on one channel, 5 seconds
apart by default; one read takes over a second. Receive the baseline before
you stop a gateway or cut the zone link. A zone event's `Ready` is what `WaitSyncReady` waits for, for the
selected sources only; a bucket event's `Status.CaughtUp` is what
`WaitBucketSyncReady` waits for.

Each read takes the fixture's topology lock and releases it before the event
is sent, so the test can stop gateways, fault the link or read other status
while the watch runs. A failed read, a gateway that cannot be reached and a
zone that has not imported the current period are `WatchGap` events that
keep the partial report.

The baseline pins what the watch observes, and these end it instead of
reading as progress:

- a new committed period or realm epoch, which any sync policy or topology
  commit makes; start a new watch for the new period;
- for a bucket watch, a bucket recreated under the same name, and the group
  changed through the fixture or outside it.

`group.WatchBucketPolicy(ctx, cfg, "west")` reports the stages of the read
`WaitBucketPolicyReady` makes, 2 seconds apart by default: the committed
period, the group's policy and the referenced bucket instances imported into
the zone, and `Status.Imported` once all three are. Start it after the policy
change; it ends with a nil cause after it has sent the imported status, and an
imported baseline is its only event. A referenced bucket that the zone has not
imported yet is that stage, `BucketsImported` false, in a successful read, so
the watch starts however long the zone's metadata sync takes; a read that
fails is retried within `QueryTimeout` for the baseline and is a `WatchGap`
later. The watch keeps the committed period, the group's
policy, the zone and the bucket instances it captured: a new committed period,
a changed group, a group removed after the watch started, a detached zone and
a recreated bucket end it.

A bucket group's `Remove` takes effect without a commit, and the destination
imports it as any other change of the bucket's metadata. Call
`WaitBucketPolicyReady` or `WatchBucketPolicy` on the removed handle to wait
for that import: it is complete when the destination's instance of the
group's bucket no longer carries the group. The destination must be one the
group's pipes selected. Every policy import, a removal included, also needs
the destination's instance at an object version (the metadata `ver`) no older
than the master's when the observation began. A destination snapshot from
before the group was created has no group either, and only that version tells
the two apart. Write objects that the removal must exclude only
after that.

`Terminate` ends a watch with `ceph.ErrInvalidRequest`, so stop it first. No
watch proves that a particular object arrived: compare the objects through
the other zone. The lifecycle that every Watch shares (baseline, gaps,
overflow and `Stop`) is in
[watching state](contexts-and-cleanup.md#watching-state).

## Gateway and administration images

Each setting selects one kind of container:

| Setting | Selects |
| --- | --- |
| `img` of `Run` | every gateway that `Run` starts |
| `Config.DestinationGatewayImage` | the `Destination` gateway of a `WithConfig` pair, instead of `img` |
| `image` of `AddZone` and `AddZonegroup` | the gateways of the added zones |
| `image` of `ReplaceGateway` | the new gateway of an existing zone |
| `SetupImage` | the administration client of every zone, instead of its cluster's rgw image |

Set `DestinationGatewayImage` to test two gateway builds in one realm from the
first start:

```go
multisite.WithConfig(multisite.Config{
	Source: source, Destination: destination,
	DestinationGatewayImage: newerRGWImage,
})
```

A gateway image that a cluster selects for another role, such as its essential
image, is refused with `ceph.ErrInvalidRequest` before anything is created. A
custom image is accepted. The check compares image names only and does not
establish which version a gateway runs, so run `radosgw --version` in the
gateway container when the test depends on it. The integration tests run a
20.2.6 realm with a 21.2.2 secondary gateway in bridge mode; other mixed pairs
are not covered.

The module follows the release of the program that does the work. The release
of a zone's gateway decides whether `CreatePipe` accepts `DestinationOwner` or
an account root user, and a refusal reports it as `Version`. The release of the
administration client decides the forms of `radosgw-admin` commands and their
output. Each release is read once per container, when an operation first needs
it, so the gateways that such a pipe needs must be running.

## Replacing a gateway

`ReplaceGateway` replaces the gateway of one zone and keeps the realm as it is,
for a test that follows a zone through a gateway upgrade:

```go
west, err := ms.ReplaceGateway(ctx, newerRGWImage, "west")
if err != nil {
	t.Fatal(err)
}
endpoint, err := west.S3Endpoint(ctx) // the published port has changed
```

The zone's native IDs, the committed and staging periods, the peer endpoint and
the test user's keys stay the same. The gateway container, its published port
and the `Source`, `Destination` or `Zone.Gateway` value change, so read them
again. A `ZonePath` from before the replacement is refused.

The old gateway is removed before the new one starts. In between, clients of
that zone get no answer while the peer zones keep accepting writes. A ready
gateway has not caught up yet: wait with `WaitSyncReady`, then poll for the
objects that a peer accepted during the gap, which can become visible later.

The call is refused while a sync policy, placement or other period change is
not published, and it changes nothing then. It is also refused when `Source`,
`Destination` or the gateway's container no longer is the one that the fixture
started for the zone. After any other error, call it again with the same zone.
What the retry does depends on the old gateway:

- It still runs: the retry starts over with all its checks.
- It has stopped or is gone: the retry continues where the first call stopped,
  and it uses a new gateway that already started instead of starting another.
- Its state cannot be read: the retry returns that error and removes nothing.
  Call it again once Docker answers.

Unless the old gateway is known to run, calls that change the topology or
publish a zonegroup sync policy are refused until a retry succeeds or finds the
old gateway running. `Terminate` cleans up at any point.

Replacing a gateway needs bridge mode; a host-network fixture returns
`ceph.ErrNotImplemented`. The integration tests replace the secondary gateway
of a pair. To upgrade several zones, call it once for each zone.

## Changing the topology

`AddZone`, `AddZonegroup` and `RemoveZone` commit a new period. Before you call
one of them, apply every zonegroup sync change with `SyncGroup.Apply` and every
created placement with `placement.Placement.Apply`. While one of them is not
applied, the call returns `ceph.ErrInvalidRequest`. An addition is refused
before it creates a zone or zonegroup, and a removal before it stops the
gateway or changes the zonegroup.

Apply one kind of change before you create the other. `CreateSyncGroup` for a
zonegroup, and a later change of such a group, return `ceph.ErrInvalidRequest`
while a created placement is not applied, and `placement.Create` on the
metadata master does the same while a sync group is not applied. Several
zonegroup sync groups can wait together, because one `Apply` publishes them all.

An `Apply` that returns an error can still have committed its period. Retry it
on the same handle until it succeeds. If you change or remove the group in the
meantime, the next zonegroup `Apply` still recognizes the period that the
fixture published, and it restarts the gateways again for the period that it
commits. Once a zonegroup sync group is applied,
the three calls also return `ceph.ErrInvalidRequest` while the committed period
holds a policy change that the fixture did not record, such as one from an
unfinished `Apply` or from another client.

These three calls, `CreateSyncGroup`, and every change, `Remove` and `Apply` of
a `SyncGroup` also need the storage cluster of every attached zone, including
a zone that leaves. The same is true for a bucket's sync group. Each call
first reads the committed period of every attached zone, because any of them
may hold a newer promotion. While one of these clusters is unavailable, for
example under `fault.PauseSite` or `fault.CrashSite`, the call fails, and a
retry fails the same way until access is restored. Make these changes before
the outage or after access is restored, and remove a zone before you terminate
its cluster. A stopped gateway does not prevent this read.

What to do after a `RemoveZone` that returned an error depends on the error:

- A first call refused because a policy change is not applied has changed
  nothing, and a retry is refused the same way. Complete the `Apply` first,
  and then call `RemoveZone` again.
- After a failed command, a lost reply or an ended context, the removal can be
  partial. Restore access to the storage clusters if that was the cause, and
  retry with the same name before any other period change in the realm.

The second order matters when the failed call committed the period without the
leaving zone but ended before the fixture recorded it. If a zonegroup sync
group has been applied and `placement.Placement.Apply` then publishes a new
period before the retry, the fixture cannot tell the two changes apart. Every
later `RemoveZone` fails, `AddZone` and `AddZonegroup` stay blocked by the
unfinished removal, and the leaving zone's gateway container stays until
`Terminate`.

A partial zone or zonegroup returned with an error stays owned by the fixture,
so terminate the fixture instead of adding the same name again.
[More zones and zonegroups](../best-practices/rgw-multisite.md#more-zones-and-zonegroups)
shows these calls in a test.

## Incremental sync timing

On gateways of a [measured patch](daemon-timing.md#rechecking-a-profile), opt in before the realm starts:

```go
multisite.WithConfig(multisite.Config{
	Source: source, Destination: destination,
	Timing: multisite.TimingProfile{IncrementalSync: true},
})
```

The same `Timing` field is available in `TopologyConfig`. It sets
`rgw_meta_sync_poll_interval` and `rgw_data_sync_poll_interval` to one second,
instead of the twenty-second caught-up default, as arguments of the owned
gateways, including later zones. Native notifications can wake these loops
earlier, so the saving per operation is not fixed. Default fixtures keep native timing. The command-line values take
precedence over central and local configuration; the gateway lifetime owns the
condition, so termination ends it without a persistent configuration override.
Other gateway releases return `ceph.ErrNotImplemented`, except before Ceph 18
where the options are missing (`ceph.ErrUnsupported`).
A partial fixture returned with an error still needs termination.

This targets already-caught-up incremental polling. Keep metadata readiness and
client byte checks; bootstrap, new-bucket initial sync, lease ownership, failure
backoff, retries, readiness timeouts and fault windows are separate
conditions. See [Fixture daemon timing](daemon-timing.md)
for what every timing profile shares.

## Sync lease period

Fixture gateways start with `rgw_sync_lease_period` 30 instead of the native
120 seconds, so that sync resumes soon after a gateway restart: a killed
gateway's sync shard leases stay taken until they expire. A gateway renews
each lease every half period and counts it as lost after one period without
a renewal, and it renews none while its reads of a source zone that does not
answer wait.
A link cut or a paused source gateway lasting more than about 15 seconds can therefore cost a shard its lease.
If the lease expires mid-batch, the shard can advance past unsynced entries and leave the zone behind even after connectivity returns.

To test a network outage without also testing lease expiry, set the period to more than twice the time the source may be unreachable.
Include TCP retransmission after the cut, which can take as long as the cut itself.

```go
multisite.WithTopologyConfig(multisite.TopologyConfig{
	Zones:  zones,
	Timing: multisite.TimingProfile{SyncLeasePeriod: 5 * time.Minute},
})
```

The period is a whole number of seconds from 30 to 238609294 (the most the
gateway's 32-bit lease arithmetic holds), on every supported
release; it is an argument of the owned gateways, including later zones, and
ends with them. Sync after a restart of such a gateway can stall for one
period. `IncrementalSync` and `SyncLeasePeriod` are independent.

## Concepts and limits

- Both zones accept writes and deletes replicate too, so a replica is not a
  backup. Users and buckets are realm metadata owned by the metadata master: a
  bucket created through another zone is forwarded to the master, which must be
  reachable.
- Replication is asynchronous: allow minutes, especially after a gateway
  restart (sync leases must expire first). Wait for a new bucket's metadata in
  every zone before writing objects into it. Resolve `S3Endpoint` again after
  any gateway restart.
- To test a zone outage, stop one gateway, keep working through the other,
  start it again and wait with `WaitSyncReady`.
- A gateway restart in one zone, including `placement.Placement.Reload` and a
  stopped zone, interrupts the other zones' data sync with it. On Tentacle
  20.2.4 the peer gateway's data-sync thread has intermittently crashed with
  SIGSEGV (exit 139, not OOM) about one sync backoff after such an outage. This
  is a crash in RGW itself; later patches were not checked. The fixture does not restart the crashed gateway or
  repeat requests, so writes through it fail; check the gateway's state before
  blaming the restarted zone.
- The fixture owns its gateways, setup clients and the HTTP bridge between
  zones. In bridge mode, that peer network is internal to Docker. Gateways
  serve host-published S3 ports through their cluster networks, including
  while a peer link is interrupted. `Terminate` leaves realm, zone
  configuration and data in the clusters.
  Do not edit periods or zones while topology changes or `SyncGroup.Apply` run.
  Serialize these period writers with `placement.Placement.Apply` in the same
  realm. If a placement update or commit is uncertain, retry the original
  placement handle successfully before publishing through this fixture.
- Sync policy: the fixture creates fresh groups only and checks every mutation
  against the native policy. A command refusal followed by an unchanged
  policy returns the error and leaves the group available for other changes.
  A zonegroup `Apply` publishes all confirmed pending groups together.
  The fixture tracks its own commits and refuses unrelated edits with
  `ceph.ErrInvalidRequest`.
  After caller cancellation, retries await the
  dispatched writer's terminal response before readback or another mutation.
  A lost transport response leaves completion unconfirmed and blocks policy
  and topology publication, even if readback would match. Dispose of the
  fixture and its Ceph clusters in that case; stopping a CLI does not establish
  that its server-side write finished. Pipe `Priority` between overlapping pipes and source-side denial in
  user mode with an ordinary user can have
  [no effect](../best-practices/rgw-multisite.md#selective-sync-with-a-sync-policy), and S3 `PutBucketReplication` rejects account-owned requests
  with `NotImplemented`. IAM non-root principals and cross-account or
  cross-tenant principal translation are refused by the helpers.
  When the gateway of a selected destination runs Ceph before 19, `CreatePipe` refuses
  `DestinationOwner` with `ceph.ErrUnsupported` before creating the pipe.
  Those gateways change the replica owner but retain the source ACL grants.
  Omitting `DestinationOwner` preserves the source ACL and owner.
- Use a [supported release](releases-and-images.md#supported-releases).
  For official 19.2.6 images, select [`ceph_bug_79803`](bug-compatibility.md#ceph_bug_79803) to start a secondary zone and [`ceph_bug_74579`](bug-compatibility.md#ceph_bug_74579) to forward bucket creates.
  Squid checks ACL grants by user ID only. Grants to the account ID leave
  each source fetch failing with EPERM, so `CreatePipe` refuses a user-mode
  pipe for an account root user with `ceph.ErrUnsupported` while the gateway of any zone runs Squid.
- On Quincy and Reef builds that hold a shard mutex across a yield during FIFO initialization,
  select [`ceph_bug_63373`](bug-compatibility.md#ceph_bug_63373) to keep concurrent data log reads from blocking every Beast worker.
- Out of scope: automatic failover, request routing between zones, recovery
  point guarantees and realistic WAN models. A zone link can still be delayed
  or made lossy in one direction with `ApplyZoneLinkProfile`, or cut with
  `InterruptZoneLink`.

Pass the path returned by `Fixture.ZonePath` unchanged to `fault.ApplySiteLinkProfile`.
The fixture checks both live gateways and their private HTTP bridge before any
path in the request is shaped. Obtain a new path after replacing a gateway.
A multisite zone selects neither an AZ nor a site.
See [replication and site faults](regional-zones.md#replication-and-site-faults) for placement and recovery.

## Related guides

- `ZoneAdmin` and RGW commands:
  [Native commands](native-commands.md#rgw-administration);
  zone links: [Fault injection](fault-injection.md);
  [Releases and images](releases-and-images.md);
  the Ceph [multisite sync policy](https://docs.ceph.com/en/tentacle/radosgw/multisite-sync-policy/)
  documentation for the native semantics.
