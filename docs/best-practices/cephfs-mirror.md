# CephFS mirror

`cephfs/mirror.Run` links a source and a destination filesystem in two
clusters and starts `cephfs-mirror` daemons. The fixture seeds and enrolls the
source directory; the service under test writes and snapshots on the source
(or reads the destination), and the test waits for the exact source snapshot
and verifies the destination state afterwards.

Snippets run inside a test function whose `ctx` has a deadline. A state that never
arrives then fails the test, and its cleanup still runs. The test binary needs a
longer [`-timeout`](README.md#give-the-test-binary-enough-time) for that:

```go
// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
// ends the process first, without the error of the wait and without cleanup.
ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
defer cancel()
```

Fragments that do not show their own `Run` use the fixture named in the scenario.

The scenarios use the helpers `mustExec`, `startClient` and `restoreOnCleanup` from
[CephFS](cephfs.md#helpers).
Import the package with an alias, because the RBD mirror package is also
named `mirror`.

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Mirror a directory and wait for a snapshot

Two independent clusters each get a filesystem. The source directory is created
first, mirroring starts, and the test waits for one exact snapshot before
reading it on the destination.

```go
import cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"

const sourceScript = `import cephfs, os, sys
fsname, phase = sys.argv[1], sys.argv[2]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=fsname.encode())
try:
    if phase == 'seed':
        fs.mkdir('/data', 0o755)
        fd = fs.open('/data/file', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
        fs.write(fd, b'mirrored bytes', 0)
        fs.fsync(fd, 0)
        fs.close(fd)
    elif phase == 'snapshot':
        fs.mkdir('/data/.snap/' + sys.argv[3], 0o755)
finally:
    fs.shutdown()
`
const readFile = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
try:
    fd = fs.open(sys.argv[2], os.O_RDONLY)
    print(fs.read(fd, 0, 1 << 20).decode())
    fs.close(fd)
finally:
    fs.shutdown()
`

func TestCephFSMirror(t *testing.T) {
	// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
	// ends the process first, without the error of the wait and without cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	sourceCluster, err := cephfs.Run(ctx, cephImage)
	testcontainers.CleanupContainer(t, sourceCluster)
	if err != nil {
		t.Fatal(err)
	}
	destinationCluster, err := cephfs.Run(ctx, cephImage)
	testcontainers.CleanupContainer(t, destinationCluster)
	if err != nil {
		t.Fatal(err)
	}
	sourceFS := cephfs.Filesystems(sourceCluster.Container)[0]
	destinationFS := cephfs.Filesystems(destinationCluster.Container)[0]
	sourceClient := startClient(t, sourceCluster)
	destinationClient := startClient(t, destinationCluster)

	mustExec(t, sourceClient, "python3", "-c", sourceScript, sourceFS.FilesystemName, "seed")

	// Registered after the clusters, so it is terminated before them.
	sourceClusterFacts, err := ceph.FactsOf(sourceCluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	mirror, err := cephfsmirror.Run(ctx, sourceClusterFacts.Images.CephFS, cephfsmirror.WithConfig(cephfsmirror.Config{
		Source:                sourceCluster.Container,
		Destination:           destinationCluster.Container,
		SourceFilesystem:      sourceFS.FilesystemName,
		DestinationFilesystem: destinationFS.FilesystemName,
		Directories:           []string{"/data"},
	}))
	if mirror != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := mirror.Terminate(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mirror.WaitDirectoryReady(ctx, "/data"); err != nil {
		t.Fatal(err)
	}

	mustExec(t, sourceClient, "python3", "-c", sourceScript, sourceFS.FilesystemName, "snapshot", "checkpoint-1")
	checkpoint, err := mirror.CaptureSourceSnapshot(ctx, "/data", "checkpoint-1")
	if err != nil {
		t.Fatal(err)
	}
	if status, err := checkpoint.WaitSynced(ctx); err != nil {
		t.Fatalf("checkpoint-1 is %s on the source: %v", status.Source, err)
	}

	got := mustExec(t, destinationClient, "python3", "-c", readFile,
		destinationFS.FilesystemName, "/data/.snap/checkpoint-1/file")
	if got != "mirrored bytes" {
		t.Fatalf("destination snapshot holds %q", got)
	}
}
```

Notes:

- `Run` takes the daemon image, usually the source cluster's CephFS role image
  from `ceph.FactsOf`. Mirroring is one way with one peer per source
  filesystem, and both clusters must use the same network mode.
- Register the clusters' cleanup first and the mirror's after, so the mirror
  is terminated first. `Terminate` leaves the Ceph principals, the peer, the
  directory policies and all data in the clusters.
- `CaptureSourceSnapshot` reads the snapshot's ID from the source, and
  `WaitSynced` waits until the daemon reports exactly that snapshot. It fails
  if the source removed the snapshot or gave its name to another one, and
  times out if a newer snapshot is synced first. It is a native report:
  compare the destination bytes separately.
- Deleting a snapshot on the source deletes it on the destination too.
  Mirroring is replication, not a backup with its own retention.
- Compare file bytes, names, symlinks, modes and owners on the destination.
  Native mirroring is not guaranteed to reproduce `user.*` extended attributes.

## Catch up after the peer link was cut

To test what the SUT sees while replication is behind, cut the daemon's link
to the destination cluster with `Daemon.InterruptPeerLink`. The daemon keeps
its source session and its directory assignment; snapshots taken meanwhile
arrive after `Restore`.

```go
import cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"

// The fixture, sourceScript and readFile as in "Mirror a directory and wait for a snapshot".
link, err := mirror.Daemons()[0].InterruptPeerLink(ctx)
if link != nil {
	restoreOnCleanup(t, "peer link", link.Restore)
}
if err != nil {
	t.Fatal(err)
}
mustExec(t, sourceClient, "python3", "-c", sourceScript, sourceFS.FilesystemName, "snapshot", "while-cut")
behind, err := mirror.CaptureSourceSnapshot(ctx, "/data", "while-cut") // asks the source only
if err != nil {
	t.Fatal(err)
}
// ... the SUT checks the destination while the snapshot cannot arrive ...
if err := link.Restore(ctx); err != nil {
	t.Fatal(err)
}
if _, err := behind.WaitSynced(ctx); err != nil {
	t.Fatal(err)
}
got := mustExec(t, destinationClient, "python3", "-c", readFile,
	destinationFS.FilesystemName, "/data/.snap/while-cut/file")
if got != "mirrored bytes" {
	t.Fatalf("destination snapshot holds %q", got)
}
```

Notes:

- `InterruptPeerLink` disconnects the daemon's container from the
  destination's bridge network. It does not stop the daemon or change the
  directory or peer policies. Host networking has no bridge endpoint and is
  refused.
- Keep a non-nil handle returned with an error; the fixture also restores it
  on `Terminate`.

## Lose a mirror daemon

With `DaemonCount: 2`, Ceph's MGR assigns each directory to one daemon and
moves it to the survivor when that daemon disappears. The test stops the
owner and waits until the other daemon serves the directory.

```go
import (
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

// The clusters, filesystems, clients and sourceScript as in
// "Mirror a directory and wait for a snapshot"; Run with DaemonCount: 2.
mirror, err := cephfsmirror.Run(ctx, sourceClusterFacts.Images.CephFS, cephfsmirror.WithConfig(cephfsmirror.Config{
	Source:                sourceCluster.Container,
	Destination:           destinationCluster.Container,
	SourceFilesystem:      sourceFS.FilesystemName,
	DestinationFilesystem: destinationFS.FilesystemName,
	Directories:           []string{"/data"},
	DaemonCount:           2,
}))
testcontainers.CleanupContainer(t, mirror)
if err != nil {
	t.Fatal(err)
}
before, err := mirror.WaitDirectoryReady(ctx, "/data")
if err != nil {
	t.Fatal(err)
}
selection, err := mirror.SelectDirectories(ctx, "/data")
if err != nil {
	t.Fatal(err)
}
owner, survivor := mirror.Daemons()[0], mirror.Daemons()[1]
if owner.DaemonName != before.DaemonName {
	owner, survivor = survivor, owner
}
timeout := 10 * time.Second
if err := owner.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
want := expect.MirrorOwners{Selection: selection, Owners: []cephfsmirror.DaemonIdentity{survivor.Identity()}}
for deadline := time.Now().Add(5 * time.Minute); ; time.Sleep(5 * time.Second) {
	var result expect.MirrorOwnersEvaluation
	observed, err := mirror.DirectoryAssignments(ctx, selection)
	if err == nil {
		result, err = want.Evaluate(observed)
	}
	if err == nil && result.Matched {
		break
	}
	if time.Now().After(deadline) {
		t.Fatalf("takeover: %v, error %v", result, err)
	}
}
mustExec(t, sourceClient, "python3", "-c", sourceScript, sourceFS.FilesystemName, "snapshot", "after-loss")
checkpoint, err := mirror.CaptureSourceSnapshot(ctx, "/data", "after-loss")
if err != nil {
	t.Fatal(err)
}
if _, err := checkpoint.WaitSynced(ctx); err != nil {
	t.Fatal(err)
}
```

Notes:

- The evaluation names the stopped member, and the takeover does not wait for
  it. `Daemon.Remove` takes the stopped
  daemon out of the membership; removing every daemon is a complete
  replication outage, and `AddDaemon` resumes with the same peer and
  directories.
- `AddDaemon` can leave existing directories on their current owners.
  To redistribute them, remove stopped members first so that every member is running, then call `RebalanceDirectories`.
  Re-registering the owned paths ends their directory watches and earlier
  selections: call `SelectDirectories` again, and name both daemons in
  `Owners` to require that each serves at least one of the directories.
- `mirror.WatchDirectory` reports the directory's owner, sync state and
  synced snapshots as they change. Receive its baseline before you stop the
  daemon. An event is a native report, not proof of the destination bytes.
- The tracked calls `BeginDirectoryAddition`, `BeginDirectoryRemoval` and
  `BeginPeerRemoval` return results whose `Released` or `Drained` proves what
  the daemons did, even after a lost reply.
