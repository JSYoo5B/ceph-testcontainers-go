package cephfs_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

const cephFSWatchScript = "/tmp/cephfs-intercluster.py"

func runCephFSMirrorDirectoryWatch(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t)
	sourceFS, err := cephfs.Start(ctx, source, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}
	destinationFS, err := cephfs.Start(ctx, destination, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, cluster := range []*ceph.Container{source, destination} {
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	expected := harness.CephFSObservedFilesystemIdentity(t, ctx, sourceFS, destinationFS)
	for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
		if err := client.CopyToContainer(ctx, []byte(harness.CephFSInterClusterScript), cephFSWatchScript, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fsCommand := func(client testcontainers.Container, filesystem string, args ...string) {
		t.Helper()
		output := harness.MultiClusterExecOutput(t, ctx, client, append([]string{"python3", cephFSWatchScript, filesystem}, args...)...)
		if summary := strings.TrimSpace(string(output)); summary != "" {
			t.Logf("CephFS %s: %s", args[0], summary)
		}
	}
	// checkpoint writes new bytes and takes a source snapshot, reads its
	// source ID independently and hands the archive of the snapshot to the
	// destination client for the byte check.
	checkpoint := func(label, name string) cephfsmirror.Snapshot {
		t.Helper()
		fsCommand(sourceClient, sourceFS.FilesystemName, "membership-checkpoint", label, name)
		snapshot := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, cephFSWatchScript, "/federation", name)
		archivePath := "/tmp/cephfs-" + name + ".json"
		fsCommand(sourceClient, sourceFS.FilesystemName, "archive", "/federation/.snap/"+name, archivePath)
		if err := destinationClient.CopyToContainer(ctx, harness.MultiClusterReadFile(t, ctx, sourceClient, archivePath), archivePath, 0o600); err != nil {
			t.Fatal(err)
		}
		return snapshot
	}
	verifyMirrored := func(name string) {
		t.Helper()
		cephFSWaitForRemoteSnapshot(t, ctx, destinationClient, destinationFS.FilesystemName, name, true)
		fsCommand(destinationClient, destinationFS.FilesystemName, harness.CephFSVerifyMirror(t, ctx, source, name, "/tmp/cephfs-"+name+".json")...)
	}
	fsCommand(sourceClient, sourceFS.FilesystemName, "seed")
	seeded := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, cephFSWatchScript, "/federation", "backup-1")

	mirrorImage := harness.StaticFacts(source).Images.CephFS
	mirror, err := cephfsmirror.Run(ctx, harness.NativeMirrorImage(t, "cephfs", mirrorImage), cephfsmirror.WithConfig(cephfsmirror.Config{
		Source: source, Destination: destination,
		SourceFilesystem: sourceFS.FilesystemName, DestinationFilesystem: destinationFS.FilesystemName,
		Directories: []string{"/federation"},
	}))
	if mirror != nil {
		t.Cleanup(func() {
			harness.ReleaseAfterDiagnostics(t, 2*time.Minute, func(ctx context.Context) {
				if mirror.Container != nil {
					harness.MultiClusterLogContainer(t, ctx, mirror.Container)
				}
			}, func(ctx context.Context) {
				if err := mirror.Terminate(ctx); err != nil {
					t.Errorf("terminate CephFS mirror: %v", err)
				}
			})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	peers, err := mirror.PeerIDs(ctx)
	if err != nil || len(peers) != 1 {
		t.Fatalf("CephFS mirror peers: got %v, error %v; want one", peers, err)
	}
	expected.PeerID = peers[0]
	// Settle the seeded checkpoint first, so that the baseline is a known
	// state and every later change comes from this test's own steps.
	harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, cephFSWatchScript, expected, "/federation", seeded)
	checkCephFSMirrorSessionBoundary(t, ctx, mirror, source, expected)
	harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, cephFSWatchScript, expected, "/federation", seeded)

	w, err := mirror.WatchDirectory(ctx, ceph.WatchConfig{Interval: 2 * time.Second, Buffer: 64}, "/federation")
	if err != nil {
		t.Fatal(err)
	}
	// Registered after the mirror's cleanup, so it runs first.
	t.Cleanup(func() {
		if err := w.Stop(); err != nil {
			t.Errorf("CephFS directory watch ended with: %v", err)
		}
	})
	baseline := <-w.Events()
	if baseline.Kind != ceph.WatchBaseline || baseline.Err != nil || !baseline.Payload.Ready || baseline.Payload.LastSyncedSnapshot == nil || *baseline.Payload.LastSyncedSnapshot != seeded {
		t.Fatalf("CephFS directory watch baseline: %+v", baseline)
	}
	harness.CephFSAssertObservedIdentity(t, *baseline.Payload, expected, "/federation")

	// A new checkpoint: the watch reports exactly its source ID and name, and
	// only then are the destination bytes checked.
	first := checkpoint("watched", "watch-1")
	synced := cephFSAwaitDirectoryWatch(t, ctx, w, expected, "the first checkpoint reported as synced", func(s cephfsmirror.DirectoryStatus) bool {
		return s.Ready && s.LastSyncedSnapshot != nil && *s.LastSyncedSnapshot == first
	})
	verifyMirrored("watch-1")
	t.Logf("CephFS directory watch: daemon %s instance %s reported source snapshot %d %q as last synced; destination bytes verified independently", synced.DaemonName, synced.InstanceID, first.ID, first.Name)

	// Receiver loss: the next checkpoint is taken only after the watch has
	// seen the directory lose its live owner.
	stopTimeout := 5 * time.Second
	if err := mirror.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	lost := cephFSAwaitDirectoryWatch(t, ctx, w, expected, "the receiver loss", func(s cephfsmirror.DirectoryStatus) bool { return !s.Ready })
	if lost.MappingState == "mapped" && len(lost.DaemonProblems) == 0 {
		t.Fatalf("a mapped non-ready directory without the stopped receiver as evidence: %+v", lost)
	}
	second := checkpoint("receiver-lost", "watch-2")
	captured := cephFSCaptureCheckpoint(t, ctx, mirror, second)
	cephFSAssertSnapshotRemainsAbsent(t, ctx, destinationClient, destinationFS.FilesystemName, "watch-2", 10*time.Second)
	if err := mirror.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// Query through registration, without waiting for the command catalog.
	// The independent watch must still see catch-up and both sets of bytes.
	session := fmt.Sprintf("%s@%d", expected.SourceFilesystem, expected.SourceFilesystemID)
	probe := harness.MultiClusterExecOutput(t, ctx, mirror, "python3", "-c", mirrorRestartProbe, session, expected.PeerID)
	t.Logf("CephFS mirror restart: %s", probe)
	resumed := cephFSAwaitDirectoryWatch(t, ctx, w, expected, "the restarted receiver catching up", func(s cephfsmirror.DirectoryStatus) bool {
		return s.Ready && s.LastSyncedSnapshot != nil && *s.LastSyncedSnapshot == second
	})
	if status, err := captured.WaitSynced(ctx); err != nil || status.Source != cephfsmirror.SourceNameCurrent || *status.Directory.LastSyncedSnapshot != second {
		t.Fatalf("checkpoint captured without a receiver: %+v %v", status, err)
	}
	verifyMirrored("watch-2")
	verifyMirrored("watch-1")
	t.Logf("CephFS directory watch: receiver loss reported as mapping=%s problems=%d; restarted instance %s reported source snapshot %d %q; destination bytes of both checkpoints verified independently", lost.MappingState, len(lost.DaemonProblems), resumed.InstanceID, second.ID, second.Name)
	if err := w.Stop(); err != nil {
		t.Fatalf("CephFS directory watch ended with: %v", err)
	}
	// The same name does not stand for the captured snapshot once the source
	// has removed it, nor after a new snapshot took the name.
	requireGone := func(want cephfsmirror.SourceNameState) {
		t.Helper()
		if status, err := captured.WaitSynced(ctx); !cephfsmirror.IsObservationGuard(err) || status.Source != want || status.Directory.Ready {
			t.Fatalf("checkpoint whose name is %s: %+v %v", want, status, err)
		}
	}
	fsCommand(sourceClient, sourceFS.FilesystemName, "remove-snapshot", "watch-2")
	requireGone(cephfsmirror.SourceNameAbsent)
	recreated := checkpoint("recreated", "watch-2")
	requireGone(cephfsmirror.SourceNameReplaced)
	if recreated.ID == second.ID {
		t.Fatalf("the source reused snapshot ID %d", second.ID)
	}
	if status, err := cephFSCaptureCheckpoint(t, ctx, mirror, recreated).WaitSynced(ctx); err != nil {
		t.Fatalf("recreated checkpoint: %+v %v", status, err)
	}
	verifyMirrored("watch-2")
	cephFSCheckClosedPolicyAdmission(t, ctx, mirror, source, destination, sourceFS, peers[0])
}

// cephFSCaptureCheckpoint captures the source snapshot want by its name and
// requires the ID that the test read on its own client.
func cephFSCaptureCheckpoint(t *testing.T, ctx context.Context, mirror *cephfsmirror.Container, want cephfsmirror.Snapshot) *cephfsmirror.SourceCheckpoint {
	t.Helper()
	captured, err := mirror.CaptureSourceSnapshot(ctx, "/federation", want.Name)
	if err != nil {
		t.Fatal(err)
	}
	if captured.Snapshot() != want {
		t.Fatalf("captured source snapshot %+v, want %+v", captured.Snapshot(), want)
	}
	return captured
}

// cephFSAwaitDirectoryWatch receives events until a successful read matches
// done, checking the fixed identities of each one. Gaps are logged and
// skipped; a closed channel fails with the cause.
func cephFSAwaitDirectoryWatch(t *testing.T, ctx context.Context, w *cephfsmirror.DirectoryWatch, expected cephfsmirror.DirectoryStatus, what string, done func(cephfsmirror.DirectoryStatus) bool) cephfsmirror.DirectoryStatus {
	t.Helper()
	timeout := time.NewTimer(4 * time.Minute)
	defer timeout.Stop()
	for {
		select {
		case event, ok := <-w.Events():
			if !ok {
				t.Fatalf("CephFS directory watch ended before %s: %v", what, w.Stop())
			}
			if event.Kind == ceph.WatchGap {
				t.Logf("CephFS directory watch gap %d: %v", event.Sequence, event.Err)
				continue
			}
			s := *event.Payload
			t.Logf("CephFS directory watch %s %d: mapping=%s instance=%s daemon=%s state=%s ready=%t last=%v problems=%v", event.Kind, event.Sequence, s.MappingState, s.InstanceID, s.DaemonName, s.State, s.Ready, s.LastSyncedSnapshot, s.DaemonProblems)
			harness.CephFSAssertObservedIdentity(t, s, expected, "/federation")
			if done(s) {
				return s
			}
		case <-timeout.C:
			t.Fatalf("CephFS directory watch did not report %s", what)
		case <-ctx.Done():
			t.Fatalf("CephFS directory watch did not report %s: %v", what, ctx.Err())
		}
	}
}

// Query in the daemon container so that starting a CLI per call cannot
// hide the short interval between command registration and peer discovery.
// A second listener can strand the registered commands on an unlinked socket.
const mirrorRestartProbe = `import json, socket, struct, sys, time
path = '/var/run/ceph/cephfs-mirror.asok'
session, peer = sys.argv[1:]
request = json.dumps({'prefix': 'fs mirror status ' + session}).encode() + b'\0'
deadline = time.monotonic() + 90
queries = 0
last = 'no reply'
while time.monotonic() < deadline:
    queries += 1
    try:
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(15)
            sock.connect(path)
            sock.sendall(request)
            with sock.makefile('rb') as stream:
                length, = struct.unpack('>I', stream.read(4))
                reply = stream.read(length)
        if reply.startswith(b'ERROR:'):
            last = reply[:160]
        elif peer in json.loads(reply).get('peers', {}):
            break
        else:
            last = 'peer absent'
    except (OSError, struct.error) as error:
        last = str(error)
    time.sleep(0.001)
else:
    raise RuntimeError('mirror peer unavailable after %d queries: %s' % (queries, last))
with open('/proc/net/unix') as table:
    rows = [line.split() for line in table]
listeners = sum(len(row) == 8 and row[3] == '00010000' and row[7] == path for row in rows)
if listeners != 1:
    raise RuntimeError('expected one mirror listener, found %d' % listeners)
print('same peer after %d queries, one listener' % queries)
`
