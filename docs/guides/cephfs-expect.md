# Checking CephFS state

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect` alongside
`cephfs` or one of its extensions when a test wants a precise verdict on an
observation it already captured, with an explanation of each mismatch. It
evaluates:

- [Client sessions after a takeover](#client-sessions-after-a-takeover)
- [MDS ranks and standbys](#mds-ranks-and-standbys)
- [Mirror directory owners](#mirror-directory-owners)
- [Scheduled snapshot retention](#scheduled-snapshot-retention)
- [Subtree owner](#subtree-owner)

A filesystem needs nothing
from this package to run, and a test that only constructs, queries or
watches a filesystem can ignore it. See
[API purpose and purpose tags](api-purpose.md) for where
this fits, and [`ceph/expect`](ceph-expect.md) for evaluations
of cluster observations.

Every expectation has one `Evaluate` method that reads only its arguments: no
query, wait, retry or `testing.T`. A mismatch is a result, listed in a
deterministic order and summarized by `String` with a bounded number of
entries. An error means there is no verdict: an invalid expectation is
`ceph.ErrInvalidRequest`, and a malformed observation is an error of its own,
never a mismatch. The result copies what it evaluated, so its diagnostics
describe that observation even after the caller reuses the input. Polling,
retries and assertion failures stay with the test.

## Client sessions after a takeover

`expect.ClientSessions` states that the clients which were connected before a
takeover are open on the daemons that hold the ranks afterwards. It reads one
`session.WatchEvent`:

- `Holders`: each rank with the name and GID of the daemon that must hold it.
- `Open`: each session by rank, client ID and full address, including the
  nonce. A client with sessions on two ranks has two entries.

A healthy MDS topology can coincide with lost sessions, and an empty `Removed`
list does not show them: the watch rebaselines a rank that another daemon took
over. The evaluation therefore reads the event's current `Payload`. Sessions of
other clients are ignored and never stand in for a missing one.

```golang
watch, err := session.Watch(ctx, fs, ceph.WatchConfig{Buffer: 64}, clientID)
if err != nil {
	t.Fatal(err)
}
defer watch.Stop() // before the fixture's cleanup
baseline := <-watch.Events()
want := expect.ClientSessions{Holders: []session.RankHolder{
	{Rank: 0, Name: zero.Name, GID: zero.GID},
	{Rank: 1, Name: standby.Name, GID: standby.GID}, // takes rank 1
}}
for _, s := range *baseline.Payload {
	want.Open = append(want.Open, expect.ClientSession{Rank: s.Rank, ID: s.ID, Address: s.Address})
}
// ... stop the MDS of rank 1 ...
var last expect.ClientSessionsEvaluation
for event := range watch.Events() { // the test's context sets the deadline
	if event.Kind == ceph.WatchGap {
		continue // no observation while the rank changes hands
	}
	if last, err = want.Evaluate(event); err != nil {
		t.Fatal(err)
	}
	if last.Matched {
		break
	}
}
if !last.Matched {
	t.Fatal(last) // ... rank 1 client.4102 missing-session: want 192.0.2.11:0/877, observed no session
}
```

| Reason | Meaning |
| --- | --- |
| `missing-rank` | No daemon holds the rank. Its sessions are not compared. |
| `holder` | Another daemon holds the rank, such as the lost one in a sample from before the takeover. |
| `missing-session` | The rank lists no session of the client. |
| `address` | The client is listed only with another address, so it is another connection. |
| `state` | The session is listed but not `open`. |

A coherent event without any session is a valid observation in which every
session is missing. A gap is an error, since it has no observation. The event
does not name the filesystem or the selected clients, so scope the watch to
include every client in `Open`.

A match covers one sample. It does not prove that a session stayed open between
samples or that its I/O works. A missing session does not prove an eviction
either: a clean unmount looks the same, and only `BlocklistEntries` tells
whether the address is blocklisted.

## MDS ranks and standbys

`expect.MDSs` states what one `fs.MDSStatus` read, or the non-nil `Payload`
of one `WatchMDSs` event, must report:

- `Ranks`: ranks that must be up:active, each with an optional holder `Name`
  and `GID` and a `NotGID` that the holder must no longer have. A takeover is
  `NotGID` set to the killed daemon's GID; pinning the baseline `GID` makes a
  restarted or replaced daemon fail as `gid`.
- `Owned`: every holder in `Ranks` is one of this fixture's daemons.
- `AllRanksActive`: every rank below the reported max_mds is up:active.
- `Exact`: no up:active rank outside `Ranks`. With no `Ranks`, it requires
  that no rank is up:active. Combined with `AllRanksActive`, `Ranks` must
  cover every required rank: an empty `Ranks`, or one that misses a rank
  below a positive `MaxMDS`, is `ceph.ErrInvalidRequest`.
- `FilesystemID` and `MaxMDS`: the native filesystem ID, so a filesystem
  recreated under the same name fails, and max_mds.
- `Standby` and `StandbyReplay`: the exact number of owned ordinary or
  replay standbys and the daemons, by name or GID, that must be among them.
  A nil list is not compared; `&expect.MDSStandbys{}` requires it empty.

`MDSEvaluation` lists each changed filesystem ID or max_mds, each inactive,
renamed, replaced, unchanged, unowned or unselected rank, and each standby
count or standby that differs.

```golang
baseline, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
old := baseline.Active[0]
// ... SIGKILL the active MDS, fail it, and restart its container ...
want := expect.MDSs{
	FilesystemID: baseline.FilesystemID,
	Ranks:        []expect.MDSRank{{Rank: 0, NotGID: old.GID}},
	Owned:        true,
	Exact:        true,
	Standby:      &expect.MDSStandbys{Count: 1, Daemons: []expect.MDSDaemon{{Name: old.Name, NotGID: old.GID}}},
}
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(*status)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // ... standby count: want 1, observed 0; standby mds.a absent
}
```

A match proves what that one FSMap reported. A rank still in replay,
reconnect or rejoin is in no list and fails as `inactive`; up:active does not
prove that clients reconnected. Unlike `fs.WaitReady`, which waits for the
configured counts, an expectation checks the identities the test names.

## Mirror directory owners

`expect.MirrorOwners` states which mirror daemons must serve a set of
directories in one `mirror.DirectoryAssignments` observation:

- `Selection`: the directories, from `mirror.SelectDirectories`. Only these
  count. Other directories in the observation are ignored.
- `Owners`: the daemons, from `Daemon.Identity`. Each selected directory must
  be on one of them, and each of them must serve at least one.

One owner states a takeover. Two owners state that both take part, in any
split. The totals of `fs snapshot mirror show distribution` cannot show this,
because a daemon can have its share in directories outside the test.

```golang
if err := mirror.RebalanceDirectories(ctx); err != nil {
	t.Fatal(err)
}
selection, err := mirror.SelectDirectories(ctx, "/logs", "/media") // after the rebalance
if err != nil {
	t.Fatal(err)
}
want := expect.MirrorOwners{Selection: selection, Owners: []cephfsmirror.DaemonIdentity{first.Identity(), added.Identity()}}
observed, err := mirror.DirectoryAssignments(ctx, selection)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := want.Evaluate(observed)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // ... /media unexpected-owner: want daemon b, observed daemon a in container 4f1c
}
```

The reasons separate what a test has to handle differently:

| Reason | Meaning |
| --- | --- |
| `filesystem`, `peer`, `registration` | The observation is of another filesystem pair, peer or registration, such as one from before a rebalance. The owners are not compared. |
| `unmapped` | The manager assigned the directory to no daemon. |
| `unexpected-owner` | Another daemon serves the directory. |
| `unused` | The owner serves none of the selected directories. |
| `not-member` | The owner is no longer a daemon of the fixture, for example because one of the same name replaced it. |
| `unavailable` | The observation could not tell, or does not cover the directory. |

Assignments move one by one after an outage or a rebalance, so poll the
observation. A stopped daemon that is not in `Owners` causes no mismatch; `String`
still names it. A match says which daemon the manager assigned. It proves
neither that a snapshot was replicated nor what the destination holds.

## Scheduled snapshot retention

`expect.SnapshotRetention` states that a snapshot schedule keeps exactly its
newest `Count` snapshots. It compares the names in one
`Lease.SnapshotListing` with the snapshot times that the test observed:

- `Count`: the retention, which must be the directory's only rule, `n=Count`.
- `History`: the schedule states that the test read before, oldest first,
  from `Lease.Watch` or `Lease.Status`.

The right number of snapshots can hide a wrong one. The module reports only
the time of its last snapshot, so keep every state: each one that raised
`Created` supplies one time. A watch can skip snapshots. After a jump from 2 to
5, only the time of the fifth is known, and `Count: 2` is undecided until the
sixth. Never fill the gap from the schedule's period.

```golang
want := expect.SnapshotRetention{Count: 2}
var last expect.SnapshotRetentionEvaluation
for event := range watch.Events() { // of lease.Watch, under the test's deadline
	if event.Kind == ceph.WatchGap {
		continue
	}
	want.History = append(want.History, *event.Payload)
	listing, err := lease.SnapshotListing(ctx)
	if errors.Is(err, ceph.ErrSampleChanged) {
		continue // the schedule moved during the listing
	}
	if err != nil {
		t.Fatal(err)
	}
	if last, err = want.Evaluate(*listing); err != nil {
		t.Fatal(err)
	}
	if last.Matched {
		break
	}
}
if !last.Matched {
	t.Fatal(last) // ... scheduled-2026-01-08-14_05_00_UTC missing; scheduled-2026-01-08-14_04_00_UTC extra
}
```

| Reason | Meaning |
| --- | --- |
| `inactive` | The module deactivated the schedule. |
| `rule` | The directory's retention is not `n=Count` alone. |
| `insufficient-history` | The time of one of the newest `Count` snapshots is unknown. The listing is undecided. |
| `moving` | A name is newer than the last counted snapshot. List again. |
| `missing` | A snapshot that must be kept is not listed. |
| `stale` | An older observed snapshot is still listed. Its pruning can be pending right after a new snapshot. |
| `extra` | A name has the time of no observed snapshot. |

Names count when they spell a UTC time as the module does, with or without
`_UTC`. Others, such as those of manual snapshots, are ignored. A name does not
prove who took a snapshot, so read the data that the test wrote before it
through the snapshot's path. A deadline that passes without a match does not
prove that a snapshot is absent.

Native times have a resolution of one second. A snapshot removed and created
again under the same name, and a schedule replaced within the second of its
creation, look like the original.

## Subtree owner

`expect.SubtreeOwner` states that one rank is authoritative for a whole
directory in one `fs.SubtreeAuthority` observation. Use it before stopping the
MDS of a tenant's rank, and again after moving the directory:

- `FilesystemID`, `Path` and `Inode`: the directory. For a pinned subvolume,
  take the path and inode from `PinPolicy`. They are those of the base
  directory, above the data directory in `Subvolume.Path`.
- `Rank` and, optionally, `GID`: the owner. A rank keeps its number when
  another daemon takes it, so set the GID to target a daemon.

```golang
policy, err := volume.PinPolicy(ctx)
if err != nil {
	t.Fatal(err)
}
want := expect.SubtreeOwner{FilesystemID: status.FilesystemID, Path: policy.Path, Inode: policy.Inode, Rank: 1, GID: holder.GID}
sample, err := fs.SubtreeAuthority(ctx, policy.Path)
if err != nil {
	t.Fatal(err) // a failed or changing sample is never a mismatch
}
result, err := want.Evaluate(*sample)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result) // ... fragment 0x10000000000.0* rank: want 1, observed 0
}
```

| Reason | Meaning |
| --- | --- |
| `filesystem`, `path` | The observation is of something else. |
| `inode` | The directory was removed and created again. |
| `boundary` | Only an ancestor is a boundary. This fails even when the ancestor is on the right rank. |
| `rank` | Another rank owns the named fragment. |
| `gid` | The rank is right, but another daemon holds it. |

Fragments are compared only when the first four agree. A split ancestor does
not tell which fragment holds a child, so none is inferred.

`PinPolicy` can show a new export rank while the old one still has the
authority. Poll the observation after changing a pin. A match does not show
which daemon serves a request, that the owner stays, or that a random or
distributed policy has converged.
