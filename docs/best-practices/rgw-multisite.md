# RGW multisite

`rgw/multisite.Run` joins fresh clusters into one realm with a zone each and
returns a `*multisite.Fixture` once every zone has committed the same period.
`Fixture.Source` is the metadata master's gateway and `Fixture.Destination`
the other zone's; both accept writes. The SUT writes through one zone's
gateway and the test checks what reaches the other. Master failover, a cut or
degraded replication link and sync policies are condition steps;
`WaitSyncReady`, `WatchSync` and [`rgw/expect`](../guides/rgw-expect.md)
verify the sync state.

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the fixture and clients named in an
earlier scenario (`ms`, `east`, `west`, `topology`, `selected`).

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Helpers

Multisite needs fresh clusters without gateways or RGW configuration, all in
the same network mode; the fixture starts the gateways itself. The scenarios
use these helpers:

```go
func startCluster(t *testing.T, opts ...testcontainers.ContainerCustomizer) *ceph.Container {
	t.Helper()
	cluster, err := ceph.Run(t.Context(), cephImage, opts...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	return cluster
}

// terminateFixture terminates the multisite fixture before the clusters,
// whose cleanups were registered earlier and therefore run later.
func terminateFixture(t *testing.T, ms *multisite.Fixture) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := ms.Terminate(ctx); err != nil {
			t.Error(err)
		}
	})
}

func newS3Client(endpoint, region, accessKey, secretKey string) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       region,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		UsePathStyle: true,
	})
}

// eventually polls check until it returns true or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before the deadline")
		}
		time.Sleep(time.Second)
	}
}
```

## Replicate between two clusters with multisite

**Goal:** an object the SUT writes through one zone appears in the other.
**Fixture:** two fresh clusters joined by `multisite.Run` with
`multisite.WithConfig`. **Hand-off:** each gateway's `S3Endpoint`, `Region`
(the zonegroup name) and the test user's `AccessKey` and `SecretKey`.
**Verification:** the object through the other zone, plus the zone's data
sync state. **Cleanup:** terminate the fixture before the clusters; a non-nil
`*Fixture` returned with an error must still be terminated.

```go
source := startCluster(t)
destination := startCluster(t)
ms, err := multisite.Run(ctx, cephImage, multisite.WithConfig(multisite.Config{
	Source: source, Destination: destination,
	SourceZone: "east", DestinationZone: "west",
}))
if ms != nil {
	terminateFixture(t, ms)
}
if err != nil {
	t.Fatal(err)
}

eastEndpoint, err := ms.Source.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
westEndpoint, err := ms.Destination.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
east := newS3Client(eastEndpoint, ms.Source.Region, ms.Source.AccessKey, ms.Source.SecretKey)
west := newS3Client(westEndpoint, ms.Destination.Region, ms.Destination.AccessKey, ms.Destination.SecretKey)

// The SUT creates a bucket through east. Wait for its metadata in west
// before any object is written into it.
if _, err := east.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("shared")}); err != nil {
	t.Fatal(err)
}
if _, err := ms.WaitSyncReady(ctx, "west"); err != nil {
	t.Fatal(err)
}
if _, err := east.PutObject(ctx, &s3.PutObjectInput{
	Bucket: aws.String("shared"), Key: aws.String("from-east"), Body: strings.NewReader("payload"),
}); err != nil {
	t.Fatal(err)
}
eventually(t, 4*time.Minute, func() bool {
	_, err := west.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String("shared"), Key: aws.String("from-east"),
	})
	return err == nil
})

// The data that west syncs from east is caught up.
status, err := ms.WaitSyncReady(ctx, "west", "east")
if err != nil {
	t.Fatal(err)
}
result, err := expect.MultisiteDataSync{Zone: "west", Source: "east", State: expect.MultisiteDataSyncCaughtUp}.Evaluate(status)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result)
}
```

`WaitSyncReady(ctx, zone, sources...)` waits up to four minutes for metadata
and the named sources' data streams to catch up; with no sources it waits for
metadata only. Wait for metadata in every zone after creating a bucket and
before writing objects into it: on Tentacle 20.2.4 objects written too early
can stay missing in the other zone while that zone reports caught up.

Both zones accept writes, and deletes replicate too, so a replica is not a
backup. Users and buckets are realm metadata owned by the metadata master
(`east` here). Create users through the master (`ms.Source.CreateUser` or
`ms.ZoneAdmin(ctx, "east", ...)`); a bucket created through another zone's
gateway is forwarded to the master, so the master must be reachable.
Replication is asynchronous: allow minutes rather than seconds, especially
after a gateway restart, whose old sync leases must expire first.

A caught-up stream is a statement about the sync log comparison, not about a
particular object: compare the S3 payloads as well.

To test a zone outage, stop one gateway (`ms.Source.Stop(ctx, &timeout)`),
keep working through the other one, start it again (`ms.Source.Start(ctx)`),
resolve `S3Endpoint` again, and wait for catch-up with `WaitSyncReady`. A
gateway restart in one zone interrupts the other zones' data sync with it. On
Tentacle 20.2.4 the peer gateway's data sync thread has intermittently crashed
(exit 139) about one sync backoff after such an outage; the fixture does not
restart it, so check the peer gateway's state before blaming the restarted
zone.

## Planned metadata master failover and failback

**Goal:** the SUT keeps working after the metadata master moves to the other
zone and back. **Condition:** a quiet, planned promotion with native
commands; the fixture moves periods between clusters.

On Ceph 20.2.4, run `period update` and `period commit` as separate commands:
the combined `period update --commit` can see an empty sync status on the new
master and refuse the promotion. Do not use `--yes-i-really-mean-it` to skip
the check.

```go
restart := func(g *rgw.Gateway) {
	timeout := 3 * time.Second
	if err := g.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// Resolve g.S3Endpoint again and wait until signed S3 requests succeed.
}

// 1. The destination must have all metadata, and nothing may write meanwhile.
if _, err := ms.WaitSyncReady(ctx, "west"); err != nil {
	t.Fatal(err)
}
// 2. Fence the old master.
timeout := 3 * time.Second
if err := ms.Source.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
// 3. Promote the destination. Move the zonegroup endpoint with its master.
peers := make(map[string]string)
for _, zone := range ms.Zones() {
	peers[zone.Name] = zone.PeerEndpoint
}
promote := func(name string) {
	for _, args := range [][]string{
		{"zone", "modify", "--master", "--default"},
		{"zonegroup", "modify", "--master", "--endpoints", peers[name]},
		{"period", "update"},
		{"period", "commit"},
	} {
		if _, err := ms.ZoneAdmin(ctx, name, args...); err != nil {
			t.Fatal(err)
		}
	}
}
promote("west")
restart(ms.Destination)
// New users and buckets are now created through west.

// 4. Bring back the old master as a secondary.
if err := ms.PullPeriod(ctx, "east", "west"); err != nil {
	t.Fatal(err)
}
if err := ms.Source.Start(ctx); err != nil {
	t.Fatal(err)
}

// Quiesce writes again before failback.
if _, err := ms.WaitSyncReady(ctx, "east"); err != nil {
	t.Fatal(err)
}
if err := ms.Destination.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
promote("east")
restart(ms.Source)
if err := ms.PullPeriod(ctx, "west", "east"); err != nil {
	t.Fatal(err)
}
if err := ms.Destination.Start(ctx); err != nil {
	t.Fatal(err)
}
```

**Verification:** `period get` in a zone (`master_zone` equals the new
master's zone ID, `ms.DestinationZoneID` after step 3), then users, buckets
and objects created after the promotion through the other zone.
`Fixture.Source` and `Destination` keep pointing at the original zones.
Automatic failover, request routing and recovery point guarantees are outside
the fixture.

## Interrupt replication between zones

**Goal:** the SUT keeps serving local writes while the zones cannot reach each
other, and the backlog replicates after the link returns. **Condition:** in
bridge mode, `InterruptZoneLink` disconnects a zone's gateway from the private
multisite HTTP bridge while its local S3 endpoint stays attached. Host-network
fixtures are refused.

A gateway renews no sync lease while its reads of a source that does not
answer wait, so a cut of more than about 15 seconds can cost a zone's sync
shards their leases with the default 30-second lease period. On Squid 19.2.5,
Tentacle 20.2.4 and Umbrella 21.2.0 that can leave objects missing while the
shard stays behind until the gateway restarts. Start the realm with a lease
period of more than twice the outage, counted until the gateway's
connections work again (TCP retransmits after a cut can take as long again as
the cut):

```go
source := startCluster(t)
destination := startCluster(t)
ms, err := multisite.Run(ctx, cephImage, multisite.WithConfig(multisite.Config{
	Source: source, Destination: destination,
	SourceZone: "east", DestinationZone: "west",
	// Long enough for a cut of about a minute.
	Timing: multisite.TimingProfile{SyncLeasePeriod: 5 * time.Minute},
}))
if ms != nil {
	terminateFixture(t, ms)
}
if err != nil {
	t.Fatal(err)
}

cut, err := ms.InterruptZoneLink(ctx, "west")
if err != nil {
	if cut != nil {
		_ = cut.Restore(context.WithoutCancel(ctx))
	}
	t.Fatal(err)
}
// Writes in east and west succeed locally but do not replicate.
if err := cut.Restore(ctx); err != nil {
	t.Fatal(err)
}
if _, err := ms.WaitSyncReady(ctx, "west", "east"); err != nil {
	t.Fatal(err)
}
if _, err := ms.WaitSyncReady(ctx, "east", "west"); err != nil {
	t.Fatal(err)
}
// Now compare the objects written during the interruption in both zones.
```

`Restore` reconnects the original address and aliases without restarting the
gateway and is retryable. A non-nil handle returned with an error must be
restored, and the fixture restores a held handle when it terminates. The
realm and period membership are unchanged. A restored endpoint
does not mean the backlog is replicated, so wait for both directions and
compare the data. The lease period is a whole number of seconds from 30 to
238609294 and applies to every owned gateway, including zones added later;
sync after a restart of such a gateway can stall for one period.

## Delay or drop one direction of the zone link

**Goal:** the SUT meets a lag in one direction only, for example writes
through `east` that `west` receives late while `east` still receives what is
written through `west`. **Condition:** `ApplyZoneLinkProfile(ctx, zone, peer,
profile)` applies netem shaping, below RGW, to the packets the gateway of
`zone` sends to the gateway of `peer` on the multisite bridge: its sync reads
of `peer` and its notifications. Connections `peer` opens to `zone` stay
unselected, so `peer` keeps syncing from `zone`, and the zones' local
endpoints are untouched. The profile names the opt-in netem helper
(`fault.NetemHelperImage`) and the shaping fields (`Delay`, `Jitter`, `Loss`,
`Rate`, packet faults); the fixture fills in the plane and the peer. Restoring
the returned lease ends the fault, and the fixture restores a held lease when
it terminates.
**Verification:** use bounded direct reads for both transitions. Start with
the shared bucket and S3 clients above. A watch can miss the entire lag
between samples, and a queued ready event may predate restoration.

```go
// Use Timing.SyncLeasePeriod as in the previous scenario.
if _, err := ms.WaitSyncReady(ctx, "west", "east"); err != nil {
	t.Fatal(err)
}
lease, err := ms.ApplyZoneLinkProfile(ctx, "west", "east", fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage, Loss: 100,
})
if err != nil {
	if lease != nil {
		_ = lease.Restore(context.WithoutCancel(ctx))
	}
	t.Fatal(err)
}

defer func() {
	if err := lease.Restore(context.WithoutCancel(ctx)); err != nil {
		t.Error(err)
	}
}()

if _, err := east.PutObject(ctx, &s3.PutObjectInput{
	Bucket: aws.String("shared"), Key: aws.String("during-loss"), Body: strings.NewReader("backlog"),
}); err != nil {
	t.Fatal(err)
}
lagCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
defer cancel()
want := expect.MultisiteDataSync{Zone: "west", Source: "east", State: expect.MultisiteDataSyncBehind}
for {
	status, err := ms.SyncStatus(lagCtx, "west")
	if err == nil {
		behind, err := want.Evaluate(status)
		if err == nil && behind.Matched && lagCtx.Err() == nil {
			break
		}
	}
	select {
	case <-lagCtx.Done():
		t.Fatalf("no east-to-west backlog observed after PUT: %v", lagCtx.Err())
	case <-time.After(time.Second):
	}
}
statusEast, err := ms.SyncStatus(ctx, "east")
if err != nil {
	t.Fatal(err)
}
fromWest, err := expect.MultisiteDataSync{Zone: "east", Source: "west", State: expect.MultisiteDataSyncCaughtUp}.Evaluate(statusEast)
if err != nil {
	t.Fatal(err)
}
if !fromWest.Matched {
	t.Error(fromWest)
}

if err := lease.Restore(ctx); err != nil {
	t.Fatal(err)
}
// Start a fresh, bounded observation only after Restore succeeds.
if _, err := ms.WaitSyncReady(ctx, "west", "east"); err != nil {
	t.Fatalf("no recovery observed after Restore: %v", err)
}
```

`MultisiteDataSyncBehind` needs a stream that is not caught up and has a
positive number of shards behind its source's log; a stream that is only not
caught up, such as one in full sync, is a mismatch. The two `SyncStatus`
reads are taken one after the other, not as one atomic state of both zones.
Metadata sync is not compared; assert `SyncStatus.Metadata` separately. No
verdict proves that a particular object arrived or is missing: compare the S3
payloads.

`WatchSync` polls every 5 seconds by default, and one read takes over a
second. Each read takes the fixture's topology lock only for that read, so
the test may fault the link or stop gateways while the watch runs. A failed
read or an unreachable gateway is a `WatchGap` event that keeps the partial
report; a new committed period or realm epoch (any sync policy or topology
commit) ends the watch. `Ready` is what `WaitSyncReady` waits for, for the
selected sources only. Stop every watch before `Terminate`, which ends a
running watch with `ceph.ErrInvalidRequest`. A loss of 100 for longer than
about 15 seconds has the same lease consequence as a cut, so keep the longer
`SyncLeasePeriod`.

`fault.ApplyZoneProfile` is a different condition: it shapes the routed
boundary between the logical availability zones of one cluster started with
`ceph.WithZoneConfig`, not the link between RGW zones (see
[regional zones](../guides/regional-zones.md)
and [Fault and Condition Reproduction](fault-and-condition-reproduction.md)).

## Faster incremental sync

**Goal:** shorter waits for already-caught-up incremental replication.
**Fixture:** opt in before the realm starts:

```go
// IncrementalSync accepts only the releases listed below.
const timingImage = "quay.io/ceph/ceph:v20.2.5"

var clusters []*ceph.Container
for range 2 {
	cluster, err := ceph.Run(ctx, timingImage)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	clusters = append(clusters, cluster)
}
ms, err := multisite.Run(ctx, timingImage, multisite.WithConfig(multisite.Config{
	Source: clusters[0], Destination: clusters[1],
	Timing: multisite.TimingProfile{IncrementalSync: true},
}))
if ms != nil {
	terminateFixture(t, ms)
}
if err != nil {
	t.Fatal(err)
}
```

`IncrementalSync` sets `rgw_meta_sync_poll_interval` and
`rgw_data_sync_poll_interval` to one second, instead of the twenty-second
caught-up default, as arguments of the owned gateways, including zones added
later. It is qualified for Ceph 19.2.7, 20.2.4, 20.2.5 and 21.2.1. Other releases
return `ceph.ErrNotImplemented` after startup, and the partial fixture still
needs termination. It does not accelerate initial full sync, new-bucket initial
sync, lease ownership, failure backoff or retries, and sets no persistent
configuration. The same `Timing` field exists in `TopologyConfig`, and
`IncrementalSync` and `SyncLeasePeriod` are independent.

## More zones and zonegroups

**Goal:** the SUT works against more than two zones, or against several
zonegroups. **Fixture:** `multisite.WithTopologyConfig`. The initial metadata master
becomes `Source` and the first remaining zone `Destination`; `Zones()` and
`Zonegroups()` list every site.

Apply zonegroup sync changes and created placements before calling `AddZone`,
`AddZonegroup` or `RemoveZone`. They return `ceph.ErrInvalidRequest` while
changes are unpublished: a joining zone builds its period from the last commit,
and a removal would publish the changes with its own commit.

```go
// One zonegroup, three zones, "a" is the metadata master.
topology, err := multisite.Run(ctx, cephImage, multisite.WithTopologyConfig(multisite.TopologyConfig{
	Realm: "application", MetadataMaster: "a",
	Zones: []multisite.ZoneConfig{
		{Name: "a", Cluster: clusterA},
		{Name: "b", Cluster: clusterB},
		{Name: "c", Cluster: clusterC},
	},
}))
if topology != nil {
	terminateFixture(t, topology)
}
if err != nil {
	t.Fatal(err)
}
for _, zone := range topology.Zones() {
	endpoint, err := zone.Gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// S3 client per zone with zone.Gateway.AccessKey, SecretKey and Region.
	_ = newS3Client(endpoint, zone.Gateway.Region, zone.Gateway.AccessKey, zone.Gateway.SecretKey)
}

// Two zonegroups. Users and bucket metadata are shared; object data
// replicates only inside each zonegroup.
config := multisite.TopologyConfig{
	Realm: "application", MasterZonegroup: "us",
	Zonegroups: []multisite.ZonegroupConfig{
		{Name: "us", MasterZone: "a", Zones: []multisite.ZoneConfig{
			{Name: "a", Cluster: clusterA},
			{Name: "b", Cluster: clusterB},
		}},
		{Name: "eu", MasterZone: "c", Zones: []multisite.ZoneConfig{
			{Name: "c", Cluster: clusterC},
		}},
	},
}
_ = config // start it with multisite.Run(ctx, img, multisite.WithTopologyConfig(config))

// Grow and shrink a running topology.
zone, err := topology.AddZone(ctx, cephImage, multisite.ZoneConfig{Name: "d", Cluster: clusterD})
if err != nil {
	t.Fatal(err)
}
t.Log("added zone", zone.Name)
group, err := topology.AddZonegroup(ctx, cephImage, multisite.ZonegroupConfig{
	Name: "ap", Zones: []multisite.ZoneConfig{{Name: "e", Cluster: clusterE}},
})
if err != nil {
	t.Fatal(err)
}
t.Log("added zonegroup", group.Name, "with local master", group.MasterZone)
if err := topology.RemoveZone(ctx, "b"); err != nil {
	t.Fatal(err)
}
// Resolve every remaining gateway's S3Endpoint again after these calls.
```

Every zone needs its own fresh cluster. `AddZone` and `AddZonegroup` restart
the running gateways to load the new period, so bridge-mode published ports
may change; a non-nil partial result returned with an error stays owned by
the fixture. `RemoveZone` detaches a non-master zone and removes its gateway,
but leaves the realm, users, pools and objects in that zone's cluster; the
last zone of a zonegroup and the current masters must be replaced or promoted
first. It reads the committed period of every attached zone, including the
leaving one, before it detaches anything. If the storage cluster of one of
them is unavailable, restore access before you retry. Do not edit periods or
zones with `ZoneAdmin` while these calls run.

On Squid 19.2.5 and Tentacle 20.2.4 a gateway asked for a bucket held by
another zonegroup answers `301` with a `Location` that names the gateway just
asked, so a client that follows redirects does not reach the owning
zonegroup; send the request to that zonegroup's gateway instead.

## Selective sync with a sync policy

This recipe replicates only objects under `published/` in one bucket, from
`east` to `west`. A zonegroup group with status `allowed` permits replication
without activating it; once it exists, only bucket groups with status
`enabled` replicate objects. Bucket metadata still replicates, so the bucket
exists in both zones; only its objects are filtered. The fixture creates fresh
groups only and checks every mutation against the native policy.

```go
// ms from multisite.Run with SourceZone "east" and DestinationZone "west".

// 1. Zonegroup permission.
permit, err := ms.CreateSyncGroup(ctx, multisite.SyncPolicyScope{},
	multisite.SyncGroupConfig{ID: "permit", Status: multisite.SyncAllowed})
if err != nil {
	t.Fatal(err)
}
if err := permit.CreateFlow(ctx, multisite.SyncFlowConfig{
	ID: "pair", Zones: []string{"east", "west"},
}); err != nil {
	t.Fatal(err)
}
if err := permit.CreatePipe(ctx, multisite.SyncPipeConfig{
	ID: "east-to-west", SourceZones: []string{"east"}, DestinationZones: []string{"west"},
}); err != nil {
	t.Fatal(err)
}
if err := permit.Apply(ctx); err != nil { // commits the period and reloads the gateways
	t.Fatal(err)
}
if _, err := ms.WaitSyncReady(ctx, "west", "east"); err != nil {
	t.Fatal(err)
}
// Resolve both S3 endpoints again and rebuild the clients.

// 2. Create the bucket through east (the metadata master) and wait for its
// metadata in west, then create the bucket policy.
selected, err := ms.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: "app-data"},
	multisite.SyncGroupConfig{ID: "published", Status: multisite.SyncEnabled})
if err != nil {
	t.Fatal(err)
}
if err := selected.CreatePipe(ctx, multisite.SyncPipeConfig{
	ID: "published", SourceZones: []string{"east"}, DestinationZones: []string{"west"},
	Prefix: "published/",
}); err != nil {
	t.Fatal(err)
}

// 3. Wait until west has imported the bucket policy, then write.
if _, err := selected.WaitBucketPolicyReady(ctx, "west"); err != nil {
	t.Fatal(err)
}
// Write app-data/published/report and app-data/private/notes through east.

// 4. Wait for the selected object, then for the bucket checkpoint.
eventually(t, 4*time.Minute, func() bool {
	_, err := west.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String("app-data"), Key: aws.String("published/report"),
	})
	return err == nil
})
status, err := selected.WaitBucketSyncReady(ctx, "published", "east", "west")
if err != nil {
	t.Fatal(err)
}
_ = status // State "incremental", CaughtUp true

// 5. Excluded objects must stay absent. Check over a window (for example
// 35 seconds), not once.
```

Zonegroup groups change only through `Apply`, which commits a new period;
bucket groups are dynamic metadata updates that need no commit, and
`WaitBucketPolicyReady` waits for the destination to import them. A commit
ends any running `WatchSync` or `WatchBucketSync`. To see the import stages
(committed period, policy, referenced bucket instances) instead of waiting,
use `selected.WatchBucketPolicy(ctx, ceph.WatchConfig{}, "west")` after the
policy change; `selected.WatchBucketSync(ctx, cfg, "published", "east",
"west")` reports the bucket checkpoint while a fault runs.

Variations:

- Tags: `Tags: []multisite.SyncObjectTag{{Key: "class", Value: "public"}}`
  selects objects carrying that tag. Several tags are ORed; with a prefix,
  both must match. The S3 client sets object tags.
- Different destination bucket: `SourceBucket` and `DestinationBucket` with
  concrete names (`&multisite.SyncBucketSelector{Name: ...}`). Both buckets
  must exist; their instance IDs are captured.
- Set `DestinationOwner` to an ordinary user created with `CreateUser`.
  On Ceph 19 and later, RGW gives that user ownership of each replica and
  replaces the source ACL with the new owner's default ACL. The source owner
  loses access unless separately authorized. If any selected destination runs
  an earlier release, `CreatePipe` returns `ceph.ErrUnsupported` before
  creating the pipe. Omit `DestinationOwner` to preserve the source ACL.
- Storage class: `DestinationStorageClass: "STANDARD_IA"` with
  `DestinationPlacements: map[string]*placement.Placement{"west": westPlacement}`
  and a concrete destination bucket. Create, publish, import and reload the
  placement in both zones first with `rgw/placement` (see [RGW S3](rgw-s3.md),
  "Placement targets and storage classes"). Before Ceph 17.2.8 a placement of
  the metadata master zone must have the class too. Check the actual class in the S3
  listing and the data in the destination pool, not only the stored policy.
- User mode: `User: replicator` replicates with that user's permissions, for
  an ordinary user or an account root user that owns both concrete buckets.
  On Ceph 20.2.4 an ordinary user does not test source-side denial: RGW
  authorises the replication read on the system path, so objects replicate
  even when the user is denied `s3:GetObject`. With an account root user, a
  destination bucket policy that denies `s3:ReplicateObject` blocks
  replication while ordinary S3 requests keep working. On Squid a user-mode
  pipe with an account root user replicates nothing, so `CreatePipe` refuses
  it with `ceph.ErrUnsupported`.
- Priority: on Ceph 20.2.4 `Priority` does not choose between overlapping
  pipes with the same prefix, so do not rely on it to pick a pipe's
  parameters.
- Changing the prefix: `selected.SetPipePrefix(ctx, "published", "reports/")`,
  then `WaitBucketPolicyReady` before writing.
- Removing: `Remove` for the bucket group (already copied objects stay), then
  `WaitBucketPolicyReady` on the removed handle until the destination's
  bucket instance no longer carries the group; write the objects the removal
  must exclude only after that. For the zonegroup group, `Remove` plus
  `Apply`.

## Pause and resume a bucket policy

Setting a bucket group to `forbidden` stops replication of new writes. After
switching back to `enabled`, new objects replicate again, but log entries
recorded while the policy was forbidden may remain unprocessed. Replay them
explicitly on a quiet fixture:

```go
if err := selected.SetStatus(ctx, multisite.SyncForbidden); err != nil {
	t.Fatal(err)
}
if _, err := selected.WaitBucketPolicyReady(ctx, "west"); err != nil {
	t.Fatal(err)
}
// BucketSyncStatus now reports State "stopped" or "disabled_or_no_sources".
// Writes to published/ are not replicated.

if err := selected.SetStatus(ctx, multisite.SyncEnabled); err != nil {
	t.Fatal(err)
}
if _, err := selected.WaitBucketPolicyReady(ctx, "west"); err != nil {
	t.Fatal(err)
}

// Replay the existing bucket logs with the current policy.
before, err := selected.BucketSyncStatus(ctx, "published", "east", "west")
if err != nil || before.State != "incremental" {
	t.Fatalf("state %q: %v", before.State, err)
}
args := []string{"bucket", "sync", "run",
	"--bucket", before.DestinationBucket.Name, "--bucket-id", before.DestinationBucket.ID,
	"--source-zone", before.SourceZoneID,
	"--source-bucket", before.SourceBucket.Name, "--source-bucket-id", before.SourceBucket.ID,
}
if _, err := ms.ZoneAdmin(ctx, before.Zone, args...); err != nil {
	t.Fatal(err)
}
if _, err := selected.WaitBucketSyncReady(ctx, "published", "east", "west"); err != nil {
	t.Fatal(err)
}
```

- For tenant buckets, pass `tenant/name` as `--bucket` and add
  `--source-tenant`.
- Pass the captured native zone ID with `--source-zone`. On Ceph 20.2.4,
  `--source-zone-id` is a sync-policy option and does not select the source
  for `bucket sync run`.
- The replay processes the existing log entries of all matching pipes,
  including deletes, so objects written while the policy was forbidden may
  replicate now.
- Do not use `bucket sync init`, marker edits, log trims or forced unlocks.
  An exit status of 0 in the `stopped` state can be a no-op and proves nothing.
- Canceling the Docker exec does not stop a running native worker. Do not
  retry an uncertain replay automatically; discard the fixture instead.

## Releases

For official Squid 19.2.6 images, build with [`ceph_bug_79803`](../guides/bug-compatibility.md#ceph_bug_79803) for the secondary zone's realm pull and [`ceph_bug_74579`](../guides/bug-compatibility.md#ceph_bug_74579) for forwarded bucket creates.
