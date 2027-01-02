# CephFS snapshot mirroring

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror` to mirror
snapshots of selected directories from a filesystem in one disposable cluster
to a filesystem in another with native `cephfs-mirror` daemons, so that a test
can check how its application behaves with snapshot replication: a checkpoint
arriving on the other side, directory reassignment when a daemon is lost, peer
replacement. The clusters, filesystems and data stay in the
[cephfs package](cephfs.md). See
[API purpose and purpose tags](api-purpose.md).

Import it with an alias, because the RBD family also uses the package name
`mirror`:

```go
import cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
```

Pass at least one directory in Config.Directories, even with NoInitialDaemons.

The fixture sets `--cephfs-mirror-directory-scan-interval 1` on every daemon
it starts, including later additions. The one-second scan shortens the wait
for directory discovery. Allow for this fixed override when measuring pickup
or reassignment latency. It sets no deadline for replication.

On Quincy 17.2.8, Reef 18.2.4 to 18.2.8 and Squid 19.2.0 to 19.2.2, build the test with
[`ceph_bug_68853`](bug-compatibility.md#ceph_bug_68853). Without it, a daemon that
synchronizes several directories at once can report a snapshot as synced
although files are empty on the destination.

## Order of use

1. **Start two clusters with filesystems** (`cephfs.Run`, or `ceph.Run` with
   `cephfs.WithFilesystems`).
2. **Start the mirror** with `cephfsmirror.Run(ctx, img,
   cephfsmirror.WithConfig(cfg))`. `img` is the daemon image (usually
   the source cluster's CephFS role image). `cfg` names the two clusters (the embedded
   `*ceph.Container`), the two filesystems and the `Directories` to mirror.
   Mirroring is one way with one peer per source filesystem. `Run` returns a
   `*cephfsmirror.Container`: it owns the daemon cohort (one by default, none
   with `NoInitialDaemons`) and the manager network attachments, and it
   coordinates the peer and directory operations. Its embedded
   `testcontainers.Container` is only the initial daemon; use `Daemons` for
   the cohort.
3. **Run the SUT** on the source and take a snapshot of a mirrored directory
   (`mkdir <dir>/.snap/<name>` through the client) as a checkpoint.
4. **Observe and verify**: `WaitDirectoryReady` (a live daemon owns the
   directory), `CaptureSourceSnapshot` right after the snapshot was taken and
   `WaitSynced` on the result, then compare the destination data
   (see [Follow one source snapshot](#follow-one-source-snapshot)). `DirectoryStatus`, `PeerIDs`,
   `RegisteredDirectories` and the daemon handles show the current state.
5. **Change the topology** when the scenario needs it: `AddDaemon`,
   `Daemon.Remove`, `RebalanceDirectories`, `Daemon.InterruptPeerLink`,
   `RemovePeer` / `RebootstrapPeer`, or the tracked calls `BeginDirectoryAddition`,
   `BeginDirectoryRemoval` and `BeginPeerRemoval`, which prove what the daemons
   did even after a lost reply.
6. **Clean up**: register the clusters' cleanup first and the mirror's after,
   so the mirror is terminated first; terminate a non-nil `*Container` even after
   an error.

```go
facts, err := ceph.FactsOf(source.Container)
if err != nil {
	t.Fatal(err)
}
mirror, err := cephfsmirror.Run(ctx, facts.Images.CephFS, cephfsmirror.WithConfig(cephfsmirror.Config{
	Source:                source.Container,
	Destination:           destination.Container,
	SourceFilesystem:      sourceFS.FilesystemName,
	DestinationFilesystem: destinationFS.FilesystemName,
	Directories:           []string{"/data"},
}))
testcontainers.CleanupContainer(t, mirror)
if err != nil {
	t.Fatal(err)
}
if _, err := mirror.WaitDirectoryReady(ctx, "/data"); err != nil {
	t.Fatal(err)
}
```

To react to a directory's assignment and replay while the SUT runs,
`mirror.WatchDirectory(ctx, cfg, directory)` polls `DirectoryStatus` in one
goroutine and sends changes on one channel: a new owner or native instance,
idle/syncing/failed, the exact source snapshot reported as current or last
synced, and the members listed in `DaemonProblems`. The baseline fixes the
filesystem and peer identities and this registration of the directory
policy; receive it before you stop a daemon or take the checkpoint. A removed
or re-added policy, a replaced peer or filesystem, and a terminated mirror or
cluster end the watch. An event is a native report, not proof of the
destination bytes: compare them separately. The lifecycle that every Watch
shares (baseline, gaps, overflow and `Stop`) is in
[watching state](contexts-and-cleanup.md#watching-state).

## Follow one source snapshot

A snapshot name can be reused, so a report of `nightly` as synced does not say
which `nightly`. `CaptureSourceSnapshot(ctx, directory, name)` reads the
snapshot's ID from the source filesystem and keeps it with the current
filesystems, peer and directory registration. It mounts the source in the
source cluster's client container and asks no daemon, so it works while every
receiver is stopped. Capture right after the snapshot was taken, change the
topology or restart the service, then call `WaitSynced` on the result:

```go
checkpoint, err := mirror.CaptureSourceSnapshot(ctx, "/data", "nightly")
if err != nil {
	t.Fatal(err)
}
// ... restart the receiver ...
status, err := checkpoint.WaitSynced(ctx)
if err != nil {
	t.Fatalf("source name %q, last report %+v: %v", status.Source, status.Directory, err)
}
// Compare the bytes of /data/.snap/nightly on the destination.
```

`WaitSynced` returns once the daemon reports exactly this snapshot as last
synced and a later source read still finds its ID under the name. It takes at
most four minutes. The error and `status.Source` tell the other outcomes apart:

| Outcome | Error | `Source` |
| --- | --- | --- |
| The source removed the snapshot | `IsObservationGuard` | `absent` |
| Another snapshot has the name | `IsObservationGuard` | `replaced` |
| The directory was registered again, or the peer or a filesystem was replaced | `IsObservationGuard` | empty |
| The source could not be read until the deadline | `context.DeadlineExceeded` | `unavailable` |
| The snapshot was not reported in time, for example because a newer one was synced first | `context.DeadlineExceeded` | `current` |

`WaitSnapshotSynced` takes an ID that the test read itself. It compares only
the reports made during the wait, so it does not notice a snapshot or a
registration that was replaced before.

## Check which daemon serves each directory

`SelectDirectories` records the current registrations of the directories that
the test is about. `DirectoryAssignments` then reads the manager's mapping of
each one and the session of every daemon twice and names the owner that both
reads agree on. An owner is a `DaemonIdentity`, a name with a container ID, so
a replacement with the name of a removed daemon is another owner. What could
not be confirmed has a `Problem` instead of an owner.

[`cephfs/expect`](cephfs-expect.md#mirror-directory-owners) compares the
result with the owners a test expects, such as one survivor after an outage or
both daemons after a rebalance. `RebalanceDirectories` registers the
directories again. Select them again after it: `DirectoryAssignments` refuses
the earlier selection.

## Update the mirror after topology changes

After `AddManager` on the source, call `AttachManagers(ctx)` before failover so the new candidate can reach the peer network.
After changing source MON addresses, use `RefreshMonitorConfig(ctx)` to update the owned daemons' local configuration.
After changing destination MON addresses, use `RefreshPeerMonitorConfig(ctx)` to update the peer's `mon_host`.
Both refuse a replaced filesystem or peer with an error that matches `ceph.ErrInvalidRequest` and `IsObservationGuard`.
Neither call restarts daemons. Stop and cold-start them to reload peer bootstrap data.

## Check a peer's work

Choose a handle from `Daemons` and pass the owned UUID from `PeerIDs` to
`daemon.PeerCounters(ctx, peerID)`. It needs two things from the daemon: the
`counter schema` command on its admin socket, and the counter group
`cephfs_mirror_peers`.

| Daemon | `PeerCounters` |
| --- | --- |
| Has both: Reef from 18.2.4, Squid, Tentacle, Umbrella | Returns the counters |
| Has the command without the group: Reef 18.2.0 to 18.2.2 | `ceph.ErrCounterMissing` |
| Has neither: Quincy | `ceph.ErrUnsupported` |

`daemon.Counters(ctx, "cephfs_mirror_peers")` returns the labeled rows with their
schema and fails in the same way.
The labels identify the source filesystem by ID and name and the remote
site and filesystem by name. The UUID comes from the checked policy and
daemon session. A missing or ambiguous match is an error.

The fields `SnapshotsSynced`, `SnapshotsDeleted`, `SnapshotsRenamed` and
`SyncFailures` count events across this daemon's directories for the peer.
`SyncBytes` counts bytes of files copied, and `AverageSyncTime` supplies a
sample count and summed seconds when present.
The replayer uses whole-second timestamps, so even a successful sync can add zero seconds.
A stalled sync can report zero failures. A rise cannot identify retries of
one snapshot. Check `WaitSnapshotSynced` and read the destination separately.

Keep a baseline per daemon and peer generation. Discard it on rebootstrap,
process or session change, replayer recreation or reset. A decrease can
reveal a reset, but two samples cannot rule out a reset followed by more work.
Directory reassignment moves future contributions between daemons.

## Concepts and limits

- The mirror owns only its daemon containers and the network attachments it
  adds. `Terminate` leaves the Ceph principals, the peer, directory policies and
  all data in the clusters. Once cleanup starts, the fixture refuses policy
  and daemon mutations, including after a cleanup error; cleanup itself remains
  retryable. A live fixture with zero daemons still accepts policy changes.
- One way, one peer per source filesystem: several daemons share one peer and
  do not fan out. Active-active writes and automatic site failover are not
  provided. Both clusters must use the same network mode;
  `Daemon.InterruptPeerLink` needs bridge networking.
- `AddDaemon` starts a process, but the MGR can leave existing assignments in place, as seen on Tentacle 20.2.4 and 20.2.5 and Umbrella 21.2.0. Later patches were not checked.
  To redistribute directories, call `RebalanceDirectories` after `AddDaemon` with all members running.
  It re-registers the owned paths, ending their existing directory watches.
  If an explicit removal lost its reply, rebalance skips that path, redistributes the other owned paths when the native policy is idle, and forgets the removed path once its absence is confirmed.
  The MGR's mirroring module can hang for good when a directory is removed while
  another assignment is changing. `RebalanceDirectories`, `RemoveDirectory`
  and `BeginDirectoryRemoval` wait for an idle native policy before dispatching
  a removal, for up to two minutes. This admission does not prove daemon
  release or fence independent native policy/topology changes. `ceph mgr fail`
  recovers a hung MGR.
- `RemoveDirectory`, `RebalanceDirectories`, `BeginDirectoryAddition` and
  `BeginDirectoryRemoval` read the whole native directory policy with the MGR
  command `fs snapshot mirror ls`. On older releases without it the fixture
  needs `rados` in the client image to read the mirroring module's internal
  omap keys in the metadata pool. It checks missing known paths with
  `dirmap`. A foreign path is invisible between key deletion and the MGR
  forgetting it. The daemon has already acknowledged release at that point.
- Plain calls only change Ceph's policy; tracked calls return receipts whose
  `Released` or `Drained` proves the daemons' side. Neither proves remote
  unlock, checkpoint completion or unchanged destination metadata.
  If a test may interrupt a tracked removal, prepare the process observer before starting the fixture as described below.
- `WaitSnapshotSynced` waits for one exact snapshot and times out if a newer
  one is synced first. Native mirroring is not guaranteed to reproduce
  `user.*` extended attributes.

## Resume after an interrupted removal

If the original daemons stop before a tracked peer or directory removal finishes, the pending removal blocks further fixture changes.

1. Before `Run`, set `Config.OriginalProcessClientFactory` to return a fresh raw `*client.Client` from `github.com/moby/moby/client` for the trusted Docker engine running the daemons.
   Honor the supplied context. The fixture owns and closes each client.
2. Before beginning the removal, check that every daemon's `ProcessObserverBindingStatus().State` is `"bound"`.
   A binding failure can leave `Run` successful but prevent acknowledgement later.
3. If the removal is interrupted, call `Daemon.Remove` on every owned daemon and check each error.
   Stopping or restarting a daemon leaves its container in place.
4. Use the removal receipt's `ProcessQuiescence` to inspect the evidence without changing the fixture.
   Call `AcknowledgeProcessQuiescence` on the receipt and check for a nil error and `Acknowledged` set to true.
   This checks the original containers' absence and watcher retirement again.
5. Use `RebootstrapPeer` for a removed peer or `AddDirectory` for a removed path, then start replacement daemons with `AddDaemon`.
   Acknowledgement neither repeats the removal nor sets `Drained` or `Released`.

The mirror daemon and validating managers remain source residents on the destination bridge.
See [replication and site faults](regional-zones.md#replication-and-site-faults) for placement and recovery.

## Related guides

- Mirror policy and daemon admin-socket commands:
  [Native commands](native-commands.md#cephfs-state-and-settings);
  [Fault injection](fault-injection.md);
  [Releases and images](releases-and-images.md).
