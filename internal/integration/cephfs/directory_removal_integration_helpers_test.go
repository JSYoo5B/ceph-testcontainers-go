package cephfs_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func testCephFSDirectoryRemovalRelease(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t, opts...)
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
	const script = "/tmp/cephfs-mirror-daemons.py"
	const probe = "/tmp/cephfs-directory-removal-probe.py"
	for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
		if err := client.CopyToContainer(ctx, []byte(harness.CephFSMirrorDaemonScript), script, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := client.CopyToContainer(ctx, []byte(cephFSDirectoryRemovalProbeScript), probe, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	directories := []string{"/daemon-a", "/daemon-b", "/daemon-c", "/daemon-d"}
	checkpoint := func(name string) map[string]cephfsmirror.Snapshot {
		t.Helper()
		harness.MultiClusterExecOutput(t, ctx, sourceClient, "python3", script, sourceFS.FilesystemName, "checkpoint", name)
		result := make(map[string]cephfsmirror.Snapshot, len(directories))
		for _, directory := range directories {
			result[directory] = harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, script, directory, name)
		}
		return result
	}
	initial := checkpoint("before-directory-removal")
	const destinationSite = "directory-release-target"
	mirror, err := cephfsmirror.Run(ctx, harness.NativeMirrorImage(t, "cephfs", harness.StaticFacts(source).Images.CephFS), cephfsmirror.WithConfig(cephfsmirror.Config{Source: source, Destination: destination, SourceFilesystem: sourceFS.FilesystemName, DestinationFilesystem: destinationFS.FilesystemName, DestinationSite: destinationSite, Directories: directories, DaemonCount: 2}))
	if mirror != nil {
		t.Cleanup(func() {
			harness.ReleaseAfterDiagnostics(t, 2*time.Minute, func(ctx context.Context) {
				for _, daemon := range mirror.Daemons() {
					harness.MultiClusterLogContainer(t, ctx, daemon)
				}
			}, func(ctx context.Context) {
				if err := mirror.Terminate(ctx); err != nil {
					t.Errorf("terminate retained directory release fixture: %v", err)
				}
			})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	peers, err := mirror.PeerIDs(ctx)
	if err != nil || len(peers) != 1 {
		t.Fatalf("original owned peer: %v %v", peers, err)
	}
	expected.PeerID = peers[0]
	waitCheckpoints := func(selected []string, snapshots map[string]cephfsmirror.Snapshot) map[string]string {
		t.Helper()
		owners := harness.CephFSWaitForMirrorDaemonAssignments(t, ctx, source, sourceFS.FilesystemName, expected.PeerID, selected, 2)
		for _, directory := range selected {
			status := harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, script, expected, directory, snapshots[directory])
			if status.InstanceID != owners[directory] {
				t.Fatal("public checkpoint disagrees with native watcher assignment")
			}
		}
		return owners
	}
	owners := waitCheckpoints(directories, initial)
	harness.CephFSWaitForDaemonSnapshots(t, ctx, destinationClient, destinationFS.FilesystemName, "before-directory-removal")
	daemons := mirror.Daemons()
	if len(daemons) != 2 {
		t.Fatal("strict native release requires the complete two-daemon cohort")
	}
	originals := make(map[string]cephFSPeerRemovalNativeWitness, len(daemons))
	for _, daemon := range daemons {
		originals[daemon.DaemonName] = cephFSReadRemovalWitness(t, ctx, source, sourceFS, expected.SourceFilesystemID, daemon, expected.PeerID, true)
		cephFSAssertDirectoryRemovalPeerTuple(t, ctx, daemon, sourceFS.FilesystemName, expected.SourceFilesystemID, expected.PeerID, mirror.DestinationClientEntity, destinationSite, destinationFS.FilesystemName)
	}
	// Keep positive ownership on both original processes so the surviving paths
	// can independently prove ongoing replication across the same cohort.
	ownerCounts := make(map[string]int)
	for _, owner := range owners {
		ownerCounts[owner]++
	}
	selected := ""
	for _, directory := range directories {
		if ownerCounts[owners[directory]] > 1 {
			selected = directory
			break
		}
	}
	if selected == "" {
		t.Fatal("selected original daemon has no positively witnessed directory")
	}
	remaining := slices.DeleteFunc(slices.Clone(directories), func(path string) bool { return path == selected })
	for _, daemon := range daemons {
		stats := cephFSReadDirectoryRemovalStats(t, ctx, daemon, sourceFS.FilesystemName, expected.SourceFilesystemID, expected.PeerID)
		if _, present := stats[selected]; !present && owners[selected] == originals[daemon.DaemonName].gid {
			t.Fatal("independent positive directory pre-witness disagrees with mapped owner")
		}
	}
	// The default single-MON fixtures' embedded handles are the CLIs. Transparent
	// counters stay in front of both CLI handles, and of each separate client
	// container, from Begin until the last observational Status. The reply fault
	// sits in front of the source CLI counter only while Begin is retried.
	// Neither replaces a native outcome.
	words := []string{"fs", "snapshot", "mirror", "ls"}
	listed, err := mgrcommand.Listed(ctx, source, words...)
	if err != nil {
		t.Fatal(err)
	}
	comparePolicy := func(stage string) []string {
		t.Helper()
		if !listed {
			return nil
		}
		decode := func(data []byte, err error) []string {
			t.Helper()
			var paths []string
			if err != nil || json.Unmarshal(data, &paths) != nil || paths == nil {
				t.Fatalf("%s: %s %v", stage, data, err)
			}
			slices.Sort(paths)
			return paths
		}
		for range 5 {
			before := decode(source.Ceph(ctx, "fs", "snapshot", "mirror", "ls", sourceFS.FilesystemName))
			keys := decode(harness.CephFSDirectoryKeys(ctx, source, sourceFS))
			after := decode(source.Ceph(ctx, "fs", "snapshot", "mirror", "ls", sourceFS.FilesystemName))
			if slices.Equal(before, after) && slices.Equal(keys, after) {
				t.Logf("%s: ls and omap agree on %q", stage, after)
				return after
			}
		}
		t.Fatalf("%s: ls and omap did not converge", stage)
		return nil
	}
	comparePolicy("registered")
	sourceCounters, restoreSource := cephFSInstallMutationCounters(t, ctx, source)
	destinationCounters, restoreDestination := cephFSInstallMutationCounters(t, ctx, destination)
	sourceCounter := sourceCounters.control
	counters := append(sourceCounters.all(), destinationCounters.all()...)
	// The observation reads both policies through the CLI handles and the
	// source watchers through the source client.
	required := []*cephFSMutationCounter{sourceCounter, destinationCounters.control}
	if sourceCounters.client != nil {
		required = append(required, sourceCounters.client)
	}
	fault := &cephFSDirectoryRemovalReplyFault{Container: sourceCounter, filesystem: sourceFS.FilesystemName, directory: selected}
	source.Container = fault
	receipt, removeErr := mirror.BeginDirectoryRemoval(ctx, selected)
	if receipt == nil || !errors.Is(removeErr, errCephFSDirectoryRemoveReplyLost) || fault.removals.Load() != 1 || !fault.lost.Load() {
		t.Fatalf("real native lost reply did not retain receipt: calls=%d error=%v", fault.removals.Load(), removeErr)
	}
	comparePolicy("remove dispatched")
	beforeGate := fault.commands.Load()
	if err := mirror.RebalanceDirectories(ctx); err == nil || fault.commands.Load() != beforeGate {
		t.Fatal("pending directory release allowed cohort/policy overlap")
	}
	if _, err := mirror.BeginPeerRemoval(ctx, expected.PeerID); err == nil || fault.commands.Load() != beforeGate {
		t.Fatal("pending directory release allowed peer teardown")
	}
	retryCtx, retryCancel := context.WithTimeout(ctx, time.Minute)
	for {
		again, retryErr := mirror.BeginDirectoryRemoval(retryCtx, selected)
		if again != receipt || fault.removals.Load() != 1 {
			retryCancel()
			t.Fatal("original fresh-context retry replaced receipt or repeated native remove")
		}
		if retryErr == nil {
			break
		}
		select {
		case <-retryCtx.Done():
			retryCancel()
			t.Fatal("original directory policy convergence after lost reply", errors.Join(retryErr, retryCtx.Err()))
		case <-time.After(500 * time.Millisecond):
		}
	}
	retryCancel()
	if err := mirror.RemoveDirectory(ctx, selected); err != nil || fault.removals.Load() != 1 {
		t.Fatal("legacy same-path retry discarded receipt or repeated absent policy removal", err)
	}
	if removals := sourceCounter.counts()["ceph fs snapshot mirror remove"]; removals != 1 {
		t.Fatalf("mutation counter is not in the native remove dispatch path: removals=%d", removals)
	}
	source.Container = sourceCounter
	var released cephfsmirror.DirectoryRemovalStatus
	cephFSRequireNoObservationalMutation(t, "directory release observation", counters, required, func() {
		releaseCtx, releaseCancel := context.WithTimeout(ctx, 3*time.Minute)
		released, err = receipt.WaitReleased(releaseCtx)
		releaseCancel()
		if err != nil || !released.Released || !released.PolicyRemoved || released.Directory != selected || released.PeerID != expected.PeerID || released.SourceFilesystem != expected.SourceFilesystem || released.DestinationFilesystem != expected.DestinationFilesystem || released.SourceFilesystemID != expected.SourceFilesystemID || released.DestinationFilesystemID != expected.DestinationFilesystemID || len(released.Daemons) != len(originals) {
			t.Fatalf("strict same-session public directory release: %+v %v", released, err)
		}
	})
	for _, daemon := range daemons {
		before := originals[daemon.DaemonName]
		after := cephFSReadRemovalWitness(t, ctx, source, sourceFS, expected.SourceFilesystemID, daemon, expected.PeerID, true)
		cephFSAssertDirectoryRemovalPeerTuple(t, ctx, daemon, sourceFS.FilesystemName, expected.SourceFilesystemID, expected.PeerID, mirror.DestinationClientEntity, destinationSite, destinationFS.FilesystemName)
		report, present := released.Daemons[daemon.DaemonName]
		if !present || report.State != "released" || report.Problem != "" || report.ContainerID != before.cid || report.InstanceID != before.gid || after != before {
			t.Fatalf("directory release changed original process/watcher/peer identity: %+v before=%+v after=%+v", report, before, after)
		}
		if _, present := cephFSReadDirectoryRemovalStats(t, ctx, daemon, sourceFS.FilesystemName, expected.SourceFilesystemID, expected.PeerID)[selected]; present {
			t.Fatal("public release accepted a path still tracked by an original replayer")
		}
	}
	if current, err := mirror.PeerIDs(ctx); err != nil || !slices.Equal(current, peers) {
		t.Fatal("directory release changed original peer policy", err)
	}
	harness.CephFSWaitForDaemonSnapshots(t, ctx, destinationClient, destinationFS.FilesystemName, "before-directory-removal")
	const pendingName = "while-directory-removed"
	// Save an independent expectation before the writer runs. The source and
	// destination could agree on the same wrong payload.
	want := make(map[string]cephFSRemovalPayload)
	for _, directory := range remaining {
		want[directory] = cephFSRemovalExpected(pendingName, directory)
	}
	pending := checkpoint(pendingName)
	harness.CephFSWaitForDaemonSnapshots(t, ctx, sourceClient, sourceFS.FilesystemName, "before-directory-removal")
	waitCheckpoints(remaining, pending)
	// Keep the first destination read immediately after the checkpoints.
	// Each invocation opens a fresh client. A later match cannot clear a
	// failure on either side, even if it has the same snapshot ID.
	read := func(side string, client testcontainers.Container, filesystem string) map[string]cephFSRemovalRead {
		t.Helper()
		raw := cephFSProbeDirectoryRemoval(t, ctx, client, filesystem, probe, "verify", pendingName, remaining)
		var reads map[string]cephFSRemovalRead
		if err := json.Unmarshal(raw, &reads); err != nil || len(reads) != len(remaining) {
			t.Fatalf("%s snapshot reads: %v, received %d paths", side, err, len(reads))
		}
		return reads
	}
	dest := read("destination", destinationClient, destinationFS.FilesystemName)
	src := read("source", sourceClient, sourceFS.FilesystemName)
	destFresh := read("destination reopen", destinationClient, destinationFS.FilesystemName)
	srcFresh := read("source reopen", sourceClient, sourceFS.FilesystemName)
	for _, directory := range remaining {
		checkpoint := pending[directory]
		t.Logf("directory=%s source_snap=%d/%s expected=%+v previous=%+v source=%+v source_reopen=%+v destination=%+v destination_reopen=%+v",
			directory, checkpoint.ID, checkpoint.Name, want[directory], cephFSRemovalExpected(initial[directory].Name, directory),
			src[directory], srcFresh[directory], dest[directory], destFresh[directory])
		if !src[directory].matches(srcFresh[directory], checkpoint.ID, want[directory]) {
			t.Errorf("source snapshot identity or byte mismatch: %s/.snap/%s", directory, checkpoint.Name)
		}
		// Destination IDs are local to that filesystem.
		if !dest[directory].matches(destFresh[directory], dest[directory].ID, want[directory]) {
			t.Errorf("destination snapshot identity or byte mismatch: %s/.snap/%s", directory, checkpoint.Name)
		}
	}
	cephFSAssertRemovedDirectorySnapshotAbsent(t, ctx, destinationClient, destinationFS.FilesystemName, probe, selected, pendingName, 10*time.Second)
	comparePolicy("purged")
	if err := mirror.AddDirectory(ctx, selected); err != nil {
		t.Fatal("released receipt did not release same-path registration gate", err)
	}
	cephFSRequireNoObservationalMutation(t, "superseded directory receipt status", counters, nil, func() {
		if old, err := receipt.Status(ctx); err == nil || old.Released || old.Directory != selected {
			t.Fatalf("old receipt adopted the newly registered path: %+v %v", old, err)
		}
	})
	restoreSource()
	restoreDestination()
	comparePolicy("registered again")
	waitCheckpoints(directories, pending)
	harness.CephFSWaitForDaemonSnapshots(t, ctx, destinationClient, destinationFS.FilesystemName, pendingName)
	fresh := checkpoint("after-directory-readd")
	waitCheckpoints(directories, fresh)
	harness.CephFSWaitForDaemonSnapshots(t, ctx, destinationClient, destinationFS.FilesystemName, "after-directory-readd")
	harness.CephFSWaitForDaemonSnapshots(t, ctx, destinationClient, destinationFS.FilesystemName, "before-directory-removal")
	harness.CephFSWaitForDaemonSnapshots(t, ctx, sourceClient, sourceFS.FilesystemName, "before-directory-removal")
	// Lose the reply to a caller-requested remove, independently confirm its
	// absence, then rebalance the other paths on these same daemons.
	original := source.Container
	legacyFault := &cephFSDirectoryRemovalReplyFault{Container: original, filesystem: sourceFS.FilesystemName, directory: selected}
	source.Container = legacyFault
	defer func() { source.Container = original }()
	if err := mirror.RemoveDirectory(ctx, selected); !errors.Is(err, errCephFSDirectoryRemoveReplyLost) {
		t.Fatalf("expected a lost reply to the explicit remove: %v", err)
	}
	for {
		paths, err := harness.CephFSDirectoryList(ctx, source, sourceFS)
		var tracked []string
		if err != nil || json.Unmarshal(paths, &tracked) != nil || tracked == nil {
			t.Fatalf("read native directory policy after explicit remove: %s, %v", paths, err)
		}
		if !slices.Contains(tracked, selected) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	// Reconcile the lost reply through the fallback once raw ls confirms
	// absence. A fresh remove can still be waiting for a daemon release.
	if listed {
		restore := mgrcommand.Hide(source, words...)
		err := mirror.RemoveDirectory(ctx, selected)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(comparePolicy("after fallback removal"), selected) {
			t.Fatal("removed directory is still tracked")
		}
	}
	// A second explicit remove fails before dispatch. Its path remains in the
	// native policy while rebalance redistributes the other desired paths.
	undispatched := &cephFSDirectoryRemovalReplyFault{Container: legacyFault, filesystem: sourceFS.FilesystemName, directory: remaining[0], cancelBeforeDispatch: true}
	source.Container = undispatched
	if err := mirror.RemoveDirectory(ctx, remaining[0]); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected undispatched remove: %v", err)
	}
	counter := &cephFSMutationCounter{Container: undispatched, includeArguments: true}
	source.Container = counter
	if err := mirror.RebalanceDirectories(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cephFSCheckRebalanceMutations(counter.counts(), sourceFS.FilesystemName, remaining[1:]); err != nil {
		t.Fatal(err)
	}
	if n := undispatched.removals.Load(); n != 1 {
		t.Fatalf("remove attempts on pending path %q: got %d, want 1", remaining[0], n)
	}
	raw, err := harness.CephFSDirectoryList(ctx, source, sourceFS)
	var tracked []string
	if err != nil || json.Unmarshal(raw, &tracked) != nil || tracked == nil {
		t.Fatalf("read rebalanced directory policy: %s, %v", raw, err)
	}
	slices.Sort(tracked)
	if !slices.Equal(tracked, slices.Sorted(slices.Values(remaining))) || !slices.Equal(mirror.RegisteredDirectories(), remaining) || legacyFault.removals.Load() != 1 {
		t.Fatalf("explicitly removed path %q after rebalance: native %v, fixture %v, expected %v, removes %d", selected, tracked, mirror.RegisteredDirectories(), remaining, legacyFault.removals.Load())
	}
	if t.Failed() {
		return
	}
	t.Logf("public strict directory release: path=%s original peer=%s two original CID/StartedAt/watcher sessions preserved; real lost reply reconciled without another delete; other three paths copied bytes while removed path stayed absent; same-path re-add superseded old receipt and copied independent checkpoints", selected, expected.PeerID)
}

func cephFSReadDirectoryRemovalStats(t *testing.T, ctx context.Context, daemon *cephfsmirror.Daemon, filesystem string, id int, peer string) map[string]json.RawMessage {
	t.Helper()
	data := harness.MultiClusterExecOutput(t, ctx, daemon, "ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "peer", "status", fmt.Sprintf("%s@%d", filesystem, id), peer)
	result, err := harness.CephFSPeerStatusDirectories(data, peer)
	if err != nil {
		t.Fatal("independent peer directory stats missing")
	}
	for directory, raw := range result {
		var stats struct {
			State   *string `json:"state"`
			Synced  *uint64 `json:"snaps_synced"`
			Deleted *uint64 `json:"snaps_deleted"`
			Renamed *uint64 `json:"snaps_renamed"`
		}
		if directory == "/" || !path.IsAbs(directory) || path.Clean(directory) != directory || json.Unmarshal(raw, &stats) != nil || stats.State == nil || !slices.Contains([]string{"idle", "syncing", "failed"}, *stats.State) || stats.Synced == nil || stats.Deleted == nil || stats.Renamed == nil {
			t.Fatal("independent native peer directory stats malformed")
		}
	}
	return result
}

func cephFSAssertDirectoryRemovalPeerTuple(t *testing.T, ctx context.Context, daemon *cephfsmirror.Daemon, filesystem string, id int, peer, client, site, destination string) {
	t.Helper()
	data := harness.MultiClusterExecOutput(t, ctx, daemon, "ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "status", fmt.Sprintf("%s@%d", filesystem, id))
	var session struct {
		Peers map[string]struct {
			Remote struct {
				Client     string `json:"client_name"`
				Site       string `json:"cluster_name"`
				Filesystem string `json:"fs_name"`
			} `json:"remote"`
		} `json:"peers"`
	}
	if json.Unmarshal(data, &session) != nil || len(session.Peers) != 1 {
		t.Fatal("independent directory release peer policy malformed")
	}
	remote, present := session.Peers[peer]
	if !present || remote.Remote.Client != client || remote.Remote.Site != site || remote.Remote.Filesystem != destination {
		t.Fatal("directory release replaced the original native peer tuple")
	}
}

type cephFSRemovalPayload struct {
	Bytes  int
	SHA256 string
}

func cephFSRemovalExpected(snapshot, directory string) cephFSRemovalPayload {
	data := bytes.Repeat([]byte(snapshot+":"+directory+":"), 1024)
	for i := range 256 {
		data = append(data, byte(i))
	}
	return cephFSRemovalPayload{len(data), fmt.Sprintf("%x", sha256.Sum256(data))}
}

type cephFSRemovalRead struct {
	ID, EndID   uint64
	Size        int
	First, Full cephFSRemovalPayload
	Exact       bool
	Problem     string
}

func (r cephFSRemovalRead) matches(reopened cephFSRemovalRead, id uint64, want cephFSRemovalPayload) bool {
	for _, read := range []cephFSRemovalRead{r, reopened} {
		if id == 0 || id > ^uint64(0)-2 || read.ID != id || read.EndID != id ||
			read.Problem != "" || read.Size != want.Bytes || !read.Exact || read.Full != want {
			return false
		}
	}
	return true
}

func cephFSProbeDirectoryRemoval(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, script, phase, snapshot string, directories []string) []byte {
	t.Helper()
	encoded, err := json.Marshal(directories)
	if err != nil {
		t.Fatal(err)
	}
	return harness.MultiClusterExecOutput(t, ctx, client, "python3", script, filesystem, phase, snapshot, string(encoded))
}

func cephFSAssertRemovedDirectorySnapshotAbsent(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, script, directory, snapshot string, duration time.Duration) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for {
		output := cephFSProbeDirectoryRemoval(t, ctx, client, filesystem, script, "absent", snapshot, []string{directory})
		t.Logf("native directory release absence: %s", output)
		if time.Now().After(deadline) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("observe removed directory snapshot absence", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

var errCephFSDirectoryRemoveReplyLost = errors.New("injected lost real native CephFS directory remove reply")

type cephFSDirectoryRemovalReplyFault struct {
	testcontainers.Container
	filesystem, directory string
	cancelBeforeDispatch  bool
	commands, removals    atomic.Int32
	lost                  atomic.Bool
}

func (f *cephFSDirectoryRemovalReplyFault) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	f.commands.Add(1)
	native := args
	if len(native) >= 3 && native[0] == "ceph" && native[1] == "--connect-timeout" {
		native = native[3:]
	}
	target := slices.Equal(native, []string{"fs", "snapshot", "mirror", "remove", f.filesystem, f.directory})
	if target {
		f.removals.Add(1)
		if f.cancelBeforeDispatch {
			return 0, nil, context.Canceled
		}
	}
	code, reader, err := f.Container.Exec(ctx, args, opts...)
	if target && err == nil && code == 0 && f.lost.CompareAndSwap(false, true) {
		if reader != nil {
			if _, err := io.Copy(io.Discard, reader); err != nil {
				return 0, nil, err
			}
		}
		return 0, nil, errCephFSDirectoryRemoveReplyLost
	}
	return code, reader, err
}

const cephFSRemovalReadScript = `import hashlib
import os

def fingerprint(data):
    return {'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()}

def read_snapshot(fs, path, expected):
    snapshot_id = fs.snap_info(path.decode())['id']
    fd = fs.open(path + b'/payload', os.O_RDONLY)
    try:
        # Keep the original read and complete short reads at the next offset.
        # Bound the sample, but include the longer pre-removal payload and
        # always probe past the expected end, even after an exact-size read.
        first = fs.read(fd, 0, len(expected) + 1)
        data = bytearray(first)
        limit = 2 * len(expected)
        while data and len(data) < limit:
            chunk = fs.read(fd, len(data), limit - len(data))
            if not chunk:
                break
            data.extend(chunk)
        size = fs.fstat(fd).st_size
    finally:
        fs.close(fd)
    return {'id': snapshot_id, 'endID': fs.snap_info(path.decode())['id'], 'size': size,
            'first': fingerprint(first), 'full': fingerprint(data), 'exact': data == expected}
`

const cephFSDirectoryRemovalProbeScript = cephFSRemovalReadScript + `import cephfs
import json
import sys

filesystem, phase, snapshot, encoded = sys.argv[1:]
directories = json.loads(encoded)
assert type(directories) is list and directories
assert snapshot and snapshot not in ('.', '..') and '/' not in snapshot and '\x00' not in snapshot
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())
proofs = {}
try:
    for directory in directories:
        assert directory in ('/daemon-a', '/daemon-b', '/daemon-c', '/daemon-d')
        path = (directory + '/.snap/' + snapshot).encode()
        if phase == 'absent':
            try:
                fs.stat(path)
            except cephfs.ObjectNotFound:
                proofs[directory] = {'snapshot': snapshot, 'absent': True}
                continue
            raise AssertionError('removed path received an unexpected snapshot: ' + directory)
        assert phase == 'verify'
        expected = (snapshot + ':' + directory + ':').encode() * 1024 + bytes(range(256))
        try:
            proofs[directory] = read_snapshot(fs, path, expected)
        except cephfs.Error as error:
            proofs[directory] = {'problem': type(error).__name__}
    print(json.dumps(proofs, sort_keys=True))
finally:
    fs.shutdown()
`
