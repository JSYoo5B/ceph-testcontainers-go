# Bucket placement

Import `github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement` to give an
application that chooses S3 storage classes or bucket placement the state its
integration test needs on an existing gateway: a fresh placement target with
its index, multipart and per-class data pools, its activation in a standalone
gateway or a realm period, and a user's default placement and placement tags.
Gateways, users and pools stay in the [rgw](rgw.md) and
[ceph](cluster.md) packages; the package starts no container. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a gateway** with `rgw.Run`, `rgw.Start` or `rgw.WithGateways`, and
   create the pools the target names with `cluster.CreatePool`.
2. **Create the target** with `placement.Create(ctx, gateway, cfg)`. It stores
   the zonegroup target and the zone mapping and returns an owned handle; it
   does not activate them.
3. **Activate it**: `Placement.Apply(ctx, gateway)` restarts a standalone
   gateway or publishes a realm period whose only change is this target. In a
   multi-cluster realm, first create a separate placement handle in each
   cluster with its own zone-local pools, before publishing the source target.
   Call `sourcePlacement.Apply(ctx, sourceGateway)`, import the resulting
   period into the destination, then call
   `destinationPlacement.Reload(ctx, destinationGateway)`. A source handle
   cannot act on the destination cluster. Resolve `S3Endpoint` again after
   either, because a restarted gateway can get a new mapped port.
   On the metadata master of a realm, apply each target before you create the
   next one; see [One unapplied change in a realm](#one-unapplied-change-in-a-realm).
4. **Hand it to the SUT**: pass `Placement.LocationConstraint` to S3
   `CreateBucket`, or make the target a user's default with
   `Placement.SetUserDefault(ctx, user, cfg)`, which also replaces the user's
   placement tags.
5. **Observe**: `Placement.Status` reads the native target and mapping;
   `rgw.User.Info` reads the user's default placement and tags.
6. **Clean up**: terminate the cluster. Placement targets are never removed or
   rolled back by this package.

```go
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := rgw.Run(ctx, image)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
for _, pool := range []string{"tiered-index", "tiered-extra", "tiered-standard", "tiered-ia"} {
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rgw"}); err != nil {
		t.Fatal(err)
	}
}
gateways, err := rgw.Gateways(ctx, cluster.Container)
if err != nil {
	t.Fatal(err)
}
if len(gateways) == 0 {
	t.Fatal("no running gateway")
}
gateway := gateways[0]
target, err := placement.Create(ctx, gateway, placement.Config{
	Name: "tiered", IndexPool: "tiered-index", DataExtraPool: "tiered-extra",
	StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: "tiered-standard"}, {Name: "STANDARD_IA", DataPool: "tiered-ia"}},
})
if err != nil {
	t.Fatal(err)
}
if err := target.Apply(ctx, gateway); err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx) // after the restart
if err != nil {
	t.Fatal(err)
}
// Create buckets with target.LocationConstraint and objects with STANDARD_IA.
```

## One unapplied change in a realm

A period publishes every stored zonegroup, so two unapplied changes cannot be
published one by one. On the metadata master, complete one change before you
start the next:

```go
first, err := placement.Create(ctx, gateway, firstConfig)
if err != nil {
	t.Fatal(err)
}
if err := first.Apply(ctx, gateway); err != nil {
	t.Fatal(err)
}
second, err := placement.Create(ctx, gateway, secondConfig) // only after first.Apply
```

- While a placement or a zonegroup sync group is not applied, `Create` returns
  `ceph.ErrInvalidRequest` and changes nothing. Apply the earlier change with
  its own handle, then create the target again.
- An `Apply` that failed can leave its change in the staging period even after
  the sync group is changed back or removed. `Create` refuses that too. Call
  `Apply` on the same sync group again, also after `Remove`, and then create the
  target.
- `multisite.Fixture.CreateSyncGroup` for a zonegroup refuses an unapplied
  placement in the same way.
- `Apply` makes the same check before it writes a staging period, so a refusal
  leaves none behind.
- On another cluster of the realm, where a handle is only used with `Reload`,
  several targets can be created before the source publishes any of them.
- A standalone gateway has no period, so `Create` refuses nothing there. Still
  apply each target before you create the next one: another placement makes the
  documents of the earlier handles stale, and their `Apply` is refused. If you
  created several, call `Apply` on the handle created last. Its restart loads the
  earlier targets too.

## Concepts and limits

- A handle records the exact native scope (realm, zonegroup and zone IDs),
  the pool IDs and the zonegroup and zone documents it created. Every
  operation refuses a replaced pool, a changed zone or zonegroup, or a gateway
  of another cluster; editing the handle's exported fields does not redirect
  an operation. A partial creation returns a handle for inspection.
- Creation refuses an existing name and never changes the zonegroup default
  or any existing bucket's placement. Index and multipart pools must be
  replicated; data pools may be erasure coded.
- `InlineData` false needs Quincy 17.2.6 or later, or any later series. Earlier
  Quincy patches always inline object data, so `Create` returns
  `ceph.ErrUnsupported` before changing anything. Leave the field nil there.
- In a realm, the zone and zonegroup must both store the realm's ID. On Quincy,
  `radosgw-admin zone create` with only a realm name stores an empty ID, and
  `Create` refuses that zone. Pass `--realm-id` as well when you create the zone
  yourself.
- A placement restart records the original gateway generation. If Docker
  loses the Stop reply while that generation is still running, every placement
  on the cluster refuses another restart of that container. Retry the original
  handle once the stop completes. If it never takes effect, inspect Docker
  and reconcile the gateway's run state.
- Before resuming a stopped gateway, the fixture checks the original pool
  IDs on the cluster and reads the startup scope and placement policy through
  a running gateway in the same scope or a control container with
  `radosgw-admin`. Both the interrupted and requested operations must admit
  the live policy. `Apply` requires the exact creation documents; `Reload`
  checks the target, its local mapping and, in a realm, its publication.
  A refusal leaves the gateway stopped. Creating another placement makes the
  documents of the earlier handles stale. In that case start the stopped
  gateway yourself, then call `Apply` on the handle created last: its restart
  loads the earlier targets too.
- Once Start succeeds, a failed confirmation can be retried on the same
  handle without cycling the gateway again. A different placement can
  request its own restart after fresh admission. A generation stopped
  externally after a restart stays stopped.
- In a realm, `Apply` needs the current metadata master and refuses a staging
  period that holds unrelated changes. A lost commit reply is checked against
  the next epoch of the same period and the exact expected policy. If an
  update or commit might still be running, the next placement publication in
  that cluster and realm first confirms that the earlier writer has stopped.
  Serialize placement publication with multisite topology and sync-policy
  changes. After an uncertain placement update or commit, retry `Apply` on the
  original handle and confirm success before using `SyncGroup.Apply` or
  another period writer. `Reload` never publishes,
  pulls or rewrites federation topology.
- `SetUserDefault` changes user metadata only. Tags nil keeps the user's tags;
  a nonempty list replaces them, and replacing matching tags with nonmatching
  ones revokes access to a restricted target. Placement tags authorize new
  bucket placement, not object access, and native caches can delay them.
- Do not race the operations with raw `radosgw-admin zonegroup`, `zone` or
  `period` edits through `Gateway.Admin`.

## Related guides

See also [Native commands](native-commands.md#rgw-administration)
for what has no typed API, [rgw/multisite](rgw-multisite.md) for realm
periods across clusters,
[Contexts and cleanup](contexts-and-cleanup.md) and
[Errors](errors.md).
