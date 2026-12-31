# Checking cluster state

Import `github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect` alongside `ceph`
when a test wants a precise verdict on an observation it already captured,
with an explanation of each mismatch. A cluster needs nothing from this
package to run, and a test that only constructs, queries or watches a
cluster can ignore it. See
[API purpose and purpose tags](api-purpose.md) for where
this fits.

Every expectation has one `Evaluate` method that reads only its arguments: no
query, wait, retry or `testing.T`. A mismatch is a result, listed in a
deterministic order and summarized by `String` with a bounded number of
entries. An error means there is no verdict: an invalid expectation is
`ceph.ErrInvalidRequest`, and a malformed observation is an error of its own,
never a mismatch. The result copies what it evaluated, so its diagnostics
describe that observation even after the caller reuses the input. Polling,
retries and assertion failures stay with the test.

## OSD membership

`expect.OSDs` states the up and in flags that selected owned OSDs must report
in one `ceph.Observer.OSDStates` observation. Select the OSDs from an earlier
`OSDStates` baseline to pin their native UUIDs, so an ID that a replacement
re-registered does not pass, and set `Exact` when no other owned OSD may
exist. `OSDEvaluation` lists each absent, replaced, down, out or unselected
OSD.

```golang
baseline, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err)
}
// ... stop and restart an OSD while the SUT runs ...
want := expect.OSDs{Select: baseline, Up: true, In: true, Exact: true}
states, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(states)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // osds [0 1] want up=true in=true exact in 2 observed: osd.1 up: want true, observed false
}
```

Unlike `ceph.Observer.WaitForClean`, which compares the cluster-wide total,
up and in OSD counts of the cluster status with the number of owned OSDs, an
expectation checks individual identities. When to use which is in
[What the waits prove about an OSD](fault-injection.md#what-the-waits-prove-about-an-osd).

## Health checks and mutes

`expect.Health` states the checks and stored mutes one
`ceph.Observer.HealthDetails` observation must report. `Require` lists checks
by native code, each with an optional severity, summary count and muted or
unmuted state; `Forbid` lists codes that must be absent. `Mutes` and `NoMutes`
list codes that must or must not have a stored mute, which a sticky mute can
keep after its check clears. `Status` compares the overall status, which
Ceph derives from the worst unmuted check, `FSID` pins the cluster, and
`Exact` allows no other check or mute. Messages are never compared, since
they carry countdowns and application data. `HealthEvaluation` lists each
absent, forbidden or unexpected check and each severity, count, mute flag or
stored mute that differs.

```golang
want := expect.Health{
	Require: []expect.HealthCheck{{Code: "OSD_DOWN", Severity: "HEALTH_WARN", Muted: expect.HealthUnmuted, Count: 1}},
	NoMutes: []string{"OSD_DOWN"},
}
health, err := observer.HealthDetails(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(health)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // health want require=[OSD_DOWN] nomutes=[OSD_DOWN] in HEALTH_OK with 0 checks, 0 mutes: OSD_DOWN absent
}
```

Ceph raises many checks only after a delay and clears them at a later
monitor tick, so a test polls with its own deadline. A cleared check does
not prove that the fault behind it is gone.

### Comparing with a baseline

`expect.HealthBaseline{Snapshot: before}` compares a later `HealthDetails` observation with one you kept.
Use it after undoing a fault, when a cluster that started with unrelated warnings should be back where it was.
Every difference is a mismatch: the overall status, an added or removed check, a severity, a count or muted flag, and a stored mute with its count, sticky flag and reported expiry.
`expect.Health` can miss these, because it skips a zero count and compares stored mutes only by code.

```golang
before, err := observer.HealthDetails(ctx)
if err != nil {
	t.Fatal(err)
}
// ... mute a check, cause it and undo the cause while the SUT runs ...
after, err := observer.HealthDetails(ctx)
if err != nil {
	t.Fatal(err)
}
result, err := expect.HealthBaseline{Snapshot: before}.Evaluate(after)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // ... OSDMAP_FLAGS mute-added: want absent, observed count=1 sticky=true expires=none
}
```

Filter `Mismatches` by `Code` and `Reason` when some changes are acceptable.
Summary and detail text is neither compared nor printed.
Two equal observations do not show that the service recovered or that nothing happened between them.

## Pool placement groups

`expect.PGs` states the PGs one `ceph.Pool.PGs` observation must report.
`Count` or `Select` names the PGs to check, so an empty report never matches
by having nothing to check. Each checked PG must report the exact `State`
(such as `active+clean`), carry the whole state tokens of `Require` and none
of `Forbid`, report the exact ordered `Up` and `Acting` vectors or an
`ActingSize`, contain the OSDs of `InUp` and `InActing` and none of `NotInUp`
and `NotInActing`, and have one of the `ActingPrimary` values. Take `Pool`
from an earlier observation, such as a baseline's `PoolAfter`, to pin the
native pool ID, so a pool recreated under the same name does not pass.
`PGEvaluation` lists each PG and condition that differs.

```golang
baseline, err := pool.PGs(ctx)
if err != nil {
	t.Fatal(err)
}
// ... stop and restart osd.2 while the SUT runs ...
want := expect.PGs{Pool: baseline.PoolAfter, Count: len(baseline.PGs), State: "active+clean", InActing: []int{2}}
snapshot, err := pool.PGs(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(snapshot)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // ... pg 3.1 state: want active+clean, observed active+undersized+degraded; pg 3.1 acting missing osd.2: observed [0 1]
}
```

Unlike `ceph.Observer.WaitForClean`, which waits for every PG of the cluster
to report active+clean, an expectation checks one pool's PGs once. The PG
reports arrive from the MGR asynchronously, so a match is no proof of write
visibility or durability, and the native `PGReady` flag is not compared.

### Splits and merges

`expect.PGResize` tells an accepted PG count from a finished one in a single `PGs` observation.
Take `FSID` and `Pool` from an observation made before the request.
With `PGResizeRecorded`, both native targets must carry the count.
With `PGResizeConverged`, the current, pending and placement counts must carry it too, and the pool must report exactly the PGs of that count.
Use it at the moment the software under test says it is done, since a later `WaitForPGCount` would hide an early answer.

```golang
want := expect.PGResize{FSID: baseline.FSID, Pool: baseline.PoolAfter, PGs: 1, Condition: expect.PGResizeConverged}
result, err := want.Evaluate(snapshot)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // pool orders/7 want 1 PGs converged in 2 reported: pg_num outstanding: want 1, observed 2; ...
}
```

`PGs.Count` compares only the number of reported PGs, which can already be right while the policy is still changing.
A `changed` mismatch means that the count moved during the observation, and an `unreported` one that Ceph omitted the field.
A match describes the counts. Check clean PGs with `expect.PGs` and the data with a client.

## Failure domains of an object

`expect.ObjectDomains` checks whether the replicas of one object sit in separate hosts, racks or zones.
It joins `Pool.ObjectPlacement` with `Observer.CRUSHHierarchy`, so it uses the live hierarchy instead of the layout the test requested.
`Replicas` selects the up set, where CRUSH wants the object, or the acting set, which serves it now.

```golang
want := expect.ObjectDomains{
	Pool: state, Object: "invoice", Replicas: expect.ObjectReplicasActing, Size: 3,
	Placement: ceph.PoolPlacement{CRUSHRoot: "default", FailureDomain: "host"},
}
for {
	object, err := pool.ObjectPlacement(ctx, "", "invoice")
	if err != nil {
		t.Fatal(err)
	}
	hierarchy, err := observer.CRUSHHierarchy(ctx)
	if errors.Is(err, ceph.ErrSampleChanged) {
		continue
	}
	if err != nil {
		t.Fatal(err)
	}
	result, err := want.Evaluate(object, hierarchy)
	if errors.Is(err, ceph.ErrSampleChanged) {
		continue // the OSDMap moved between the two reads
	}
	if err != nil {
		t.Fatal(err)
	}
	if !result.Matched {
		t.Fatal(result) // ... host host-a (-2) shared-domain: want one replica, observed osds [0 1]
	}
	break
}
```

With a `DeviceClass`, the check follows the class branch that the rule uses, so the bucket names carry the class, as in `host-a~fast`.
Rules other than the simple replicated ones, including those of erasure-coded pools, give an error instead of a verdict.
An object that was never written maps to OSDs as well. Check that it exists, and its bytes, through a client.

## MON quorum

`expect.Monitors` states the monmap members and the quorum of one
`ceph.Observer.QuorumStatus` observation. `Members` and `Quorum` are exact
name sets; `MemberCount` and `QuorumSize` count them for a test whose MONs
get new names, such as a rolling replacement. `FSID` pins the cluster, so a
rebuilt cluster that reuses the MON names does not pass. Every set field is a
condition and a zero field is not checked. `MonitorEvaluation` names each
member that is absent, unexpected, out of the quorum or in it unexpectedly.

```golang
// ... stop mon.c while the SUT runs ...
want := expect.Monitors{Members: []string{"a", "b", "c"}, Quorum: []string{"a", "b"}}
status, err := observer.QuorumStatus(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(status)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // mons want members [a b c] quorum [a b] in monmap [a b c] quorum [a b c]: mon.c in quorum
}
```

A quorum that is not a majority of the expected members is an invalid
request, since a `QuorumStatus` answer always comes from a majority. A match
does not say which MON leads or that a member out of the quorum has stopped.
Unlike `ceph.Observer.WaitForQuorum`, which accepts any majority, an
expectation names the members the test requires.

### Local reports without a quorum

`expect.Monitors` needs an answer from a quorum.
While the management path is down, collect `MonitorContainer.LocalStatus` from each MON and evaluate the reports with `expect.MonitorAgreement`.
`Members` lists the monmap by rank, and `Responders` names the MONs that must report, so a missing or repeated answer never passes.

```golang
want := expect.MonitorAgreement{
	FSID: baseline.FSID, MonMapEpoch: baseline.MonMapEpoch, Members: baseline.Members,
	Responders: baseline.Members, Quorum: []string{"c", "d", "e"},
	PriorElectionEpoch: baseline.ElectionEpoch,
}
result, err := want.Evaluate(reports)
```

The members of `Quorum` must all report that quorum in one election epoch, with one leader.
`PriorElectionEpoch` additionally requires a new election, and `Generations` that the processes did not restart.
Every other responder must report an empty quorum.

An empty non-nil `Quorum` requires that of all responders.
Two isolated MONs satisfy it while the other three still serve clients, so select every member before you call it an outage.
The reports are not simultaneous. Repeat the collection over a window and check clients separately.

## MGR registrations

`expect.Managers` states the MGRMap of one `ceph.Observer.ManagerStatus`
observation, or of the non-nil `Payload` of a `ceph.ManagerWatchEvent`. `Available`
is always compared. `Active` names the active MGR, `ActiveGID` pins its
registration so a restart under the same name does not pass, and
`FormerGID` requires an active MGR with any GID other than an earlier one,
which states a failover. `Standbys` is the exact set of standby names, with
an empty non-nil slice for none, and `StandbyCount` counts them.
`ManagerEvaluation` names the field that differs and each absent or
unexpected standby.

```golang
before, err := observer.ManagerStatus(ctx)
if err != nil {
	t.Fatal(err)
}
// ... fail the active MGR while the SUT runs ...
want := expect.Managers{Available: true, Active: before.Standbys[0].Name, FormerGID: before.ActiveGID}
status, err := observer.ManagerStatus(ctx)
if err != nil {
	t.Fatal(err)
}
result, err := want.Evaluate(status)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // ...: active: want mgr.b, observed mgr.a; active gid: want other than 4100, observed 4100
}
```

A match does not prove that a module serves requests or that a stopped MGR
has exited. Unlike `ceph.Observer.WaitForClean`, which requires only an
available MGR, an expectation names the registrations the test requires.

### Promotion and return

Use `expect.ManagerPromotion{Standby: "b", StandbyGID: 9}` when the **same registration** must take over.
Choose the name and GID together from the settled baseline, since a restarting daemon can leave several entries with one name.
Pass that baseline and a later map to `Evaluate`.
Both must come from the same cluster, which you can ensure by using a single `WatchManagers` stream and skipping events with a nil payload.
`ManagerStatus` has no FSID.

A match requires an advancing epoch and the selected standby active and available.
For the return checkpoint, set `RequireReturn` and compare the original baseline with the new sample.
The former active must now appear as a standby with a GID absent from the baseline.
Neither checkpoint accounts for intervening changes or proves uninterrupted service.
Check the module separately with the client under test.

## Counter increases

`expect.CounterIncrease` checks that one cumulative count grew by at least `Minimum` between two counter snapshots.
It reads an integer counter or the `Count` of an average, selected by the field name and the complete label set.

```golang
before, err := gateway.Counters(ctx, "rgw")
if err != nil {
	t.Fatal(err)
}
// ... the client sends a request and checks its answer ...
after, err := gateway.Counters(ctx, "rgw")
if err != nil {
	t.Fatal(err)
}
result, err := expect.CounterIncrease{Field: "req", Minimum: 1}.Evaluate(before, after)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // rgw.a rgw.req{} want increase >= 1: start: want ..., observed ...
}
```

`Comparable` is false when the snapshots support no comparison: another daemon, container or start time, a missing row or field, a gauge, changed units or a count that went down.
Take a new baseline then. When it is true, `Increase` holds the exact difference.

For an MDS, compare `FilesystemID` and the rank and GID of `Active` in the two `MDSCounterSnapshot` values first.
An MDS that fails and returns in the same container keeps its name and start time, and only the GID shows it.

A reset followed by enough work goes unnoticed, and background requests count as well, so a match does not attribute the work to your client.
A release that reports no native type for a field gives no comparison.
[Daemon counters](native-commands.md#daemon-counters) describes the groups and the limits of each release.
