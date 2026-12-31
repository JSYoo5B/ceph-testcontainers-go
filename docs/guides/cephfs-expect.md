# Checking CephFS state

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect` alongside
`cephfs` or `cephfs/mirror` when a test wants a precise verdict on an
observation it already captured, with an explanation of each mismatch. It
evaluates [MDS ranks and standbys](#mds-ranks-and-standbys) and
[the owners of mirrored directories](#mirror-directory-owners). A filesystem needs nothing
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
