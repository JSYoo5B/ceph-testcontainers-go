package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsexpect "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func RunCephFSMirrorDaemonTopology(t *testing.T, host bool, explicitRebalance ...bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()

	f, daemons, initial := newMirrorTopology(t, ctx, host)
	owners := f.assignments(t, ctx, 2)
	f.waitCheckpoints(t, ctx, initial, owners, "")
	CephFSWaitForDaemonSnapshots(t, ctx, f.destinationClient, f.destinationName, "initial")
	selection := f.selectDirectories(t, ctx)
	f.requireOwners(t, ctx, selection, owners, daemons...)
	f.requireUnusedOwner(t, ctx, daemons[0], daemons[1])

	stoppedID, takenOver := f.stopOwner(t, ctx, daemons[0], daemons[1], selection, owners)
	rebalance := len(explicitRebalance) != 0 && explicitRebalance[0]
	replacement, retired := f.replaceOwner(t, ctx, daemons[0], daemons[1], takenOver, stoppedID, rebalance)
	resumed := f.zeroDaemonOutage(t, ctx, daemons[1], replacement, retired)
	if rebalance && !host {
		f.isolatePeer(t, ctx, resumed)
	}
}

type mirrorTopology struct {
	source, destination             *ceph.Container
	sourceClient, destinationClient testcontainers.Container
	sourceName, destinationName     string
	directories                     []string
	expected                        cephfsmirror.DirectoryStatus
	mirror                          *cephfsmirror.Container
}

func mirrorTopologyDirectories() []string {
	return []string{"/daemon-a", "/daemon-b", "/daemon-c", "/daemon-d"}
}

func newMirrorTopology(t *testing.T, ctx context.Context, host bool) (*mirrorTopology, []*cephfsmirror.Daemon, map[string]cephfsmirror.Snapshot) {
	t.Helper()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	source, destination, sourceClient, destinationClient := NewMultiClusterPair(t, opts...)
	sourceFS, err := cephfs.Start(ctx, source, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}
	destinationFS, err := cephfs.Start(ctx, destination, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, cluster := range []*ceph.Container{source, destination} {
		if err := ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	expected := CephFSObservedFilesystemIdentity(t, ctx, sourceFS, destinationFS)
	for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
		if err := client.CopyToContainer(ctx, []byte(CephFSMirrorDaemonScript), "/tmp/cephfs-mirror-daemons.py", 0o600); err != nil {
			t.Fatal(err)
		}
	}
	directories := mirrorTopologyDirectories()

	f := &mirrorTopology{
		source: source, destination: destination,
		sourceClient: sourceClient, destinationClient: destinationClient,
		sourceName: sourceFS.FilesystemName, destinationName: destinationFS.FilesystemName,
		directories: directories, expected: expected,
	}
	initial := f.checkpoint(t, ctx, "initial")
	image := StaticFacts(source).Images.CephFS
	mirror, err := cephfsmirror.Run(ctx, NativeMirrorImage(t, "cephfs", image), cephfsmirror.WithConfig(cephfsmirror.Config{
		Source: source, Destination: destination,
		SourceFilesystem: sourceFS.FilesystemName, DestinationFilesystem: destinationFS.FilesystemName,
		Directories: directories, DaemonCount: 2,
	}))
	if mirror != nil {
		t.Cleanup(func() {
			if t.Failed() {
				logCtx, logCancel := context.WithTimeout(context.Background(), 20*time.Second)
				for _, daemon := range mirror.Daemons() {
					MultiClusterLogContainer(t, logCtx, daemon.Container)
				}
				for _, manager := range clusteraccess.Managers(t, source) {
					if manager != nil && manager.Container != nil {
						MultiClusterLogContainer(t, logCtx, manager.Container)
					}
				}
				for _, args := range [][]string{
					{"fs", "snapshot", "mirror", "show", "distribution", sourceFS.FilesystemName},
					{"fs", "snapshot", "mirror", "daemon", "status"},
				} {
					output, err := source.Ceph(logCtx, args...)
					t.Logf("final native mirror topology: %s error=%v", output, err)
				}
				logCancel()
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanupCancel()
			if err := mirror.Terminate(cleanupCtx); err != nil {
				t.Errorf("terminate CephFS mirror daemon topology: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	daemons := mirror.Daemons()
	if len(daemons) != 2 || daemons[0].DaemonName != "a" || daemons[1].DaemonName != "b" || mirror.Container != daemons[0] {
		t.Fatalf("initial two-daemon inventory: %+v", daemons)
	}
	peers, err := mirror.PeerIDs(ctx)
	if err != nil || len(peers) != 1 {
		t.Fatalf("shared mirror peer policy: peers=%v error=%v", peers, err)
	}

	f.expected.PeerID = peers[0]
	f.mirror = mirror
	return f, daemons, initial
}

func (f *mirrorTopology) assignments(t *testing.T, ctx context.Context, count int, retired ...string) map[string]string {
	t.Helper()
	return CephFSWaitForMirrorDaemonAssignments(t, ctx, f.source, f.sourceName, f.expected.PeerID, f.directories, count, retired...)
}

func (f *mirrorTopology) checkpoint(t *testing.T, ctx context.Context, name string) map[string]cephfsmirror.Snapshot {
	t.Helper()
	MultiClusterExecOutput(t, ctx, f.sourceClient, "python3", "/tmp/cephfs-mirror-daemons.py", f.sourceName, "checkpoint", name)
	checkpoints := make(map[string]cephfsmirror.Snapshot, len(f.directories))
	for _, directory := range f.directories {
		checkpoints[directory] = CephFSReadSourceSnapshot(t, ctx, f.sourceClient, f.sourceName, "/tmp/cephfs-mirror-daemons.py", directory, name)
	}
	return checkpoints
}

func (f *mirrorTopology) waitCheckpoints(t *testing.T, ctx context.Context, checkpoints map[string]cephfsmirror.Snapshot, owners map[string]string, stoppedMember string) {
	t.Helper()
	for _, directory := range f.directories {
		status := CephFSWaitObservedSnapshot(t, ctx, f.mirror, f.sourceClient, "/tmp/cephfs-mirror-daemons.py", f.expected, directory, checkpoints[directory])
		if status.InstanceID != owners[directory] {
			t.Fatalf("public CephFS directory owner disagrees with independent native dirmap: directory=%s status=%+v owners=%v", directory, status, owners)
		}
		if stoppedMember != "" {
			if status.DaemonName == stoppedMember || status.DaemonProblems[stoppedMember] == "" {
				t.Fatalf("public CephFS checkpoint lost unrelated stopped member: directory=%s status=%+v", directory, status)
			}
			observed, observationErr := f.mirror.DirectoryStatus(ctx, directory)
			if observationErr == nil || !observed.Ready || observed.DaemonProblems[stoppedMember] == "" || observed.DaemonName == stoppedMember || observed.InstanceID != owners[directory] {
				t.Fatalf("CephFS partial member status did not retain live selected owner and stopped member problem: status=%+v error=%v", observed, observationErr)
			}
			CephFSAssertObservedIdentity(t, observed, f.expected, directory)
		}
	}
}

func (f *mirrorTopology) selectDirectories(t *testing.T, ctx context.Context, directories ...string) cephfsmirror.DirectorySelection {
	t.Helper()
	if len(directories) == 0 {
		directories = f.directories
	}
	selection, err := f.mirror.SelectDirectories(ctx, directories...)
	if err != nil {
		t.Fatal(err)
	}
	return selection
}

// awaitOwners observes the selection until its evaluation satisfies done, and
// returns that evaluation. The native map already converged, so this only
// retries reads that a concurrent native change or a failed query spoiled.
func (f *mirrorTopology) awaitOwners(t *testing.T, ctx context.Context, want cephfsexpect.MirrorOwners, what string, done func(cephfsexpect.MirrorOwnersEvaluation) bool) cephfsexpect.MirrorOwnersEvaluation {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last cephfsexpect.MirrorOwnersEvaluation
	var queryErr error
	for {
		observed, err := f.mirror.DirectoryAssignments(waitCtx, want.Selection)
		if cephfsmirror.IsObservationGuard(err) {
			t.Fatalf("%s: %v", what, err)
		}
		if err == nil {
			if last, err = want.Evaluate(observed); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			if done(last) {
				t.Logf("%s: %v", what, last)
				return last
			}
		} else {
			queryErr = err
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("%s: last evaluation %v, last query error %v", what, last, queryErr)
		case <-time.After(time.Second):
		}
	}
}

// requireOwners requires exactly these owners from the public observation and
// compares each assignment with the manager's map, which owners holds, and
// each owner with the directories that its own admin socket lists.
func (f *mirrorTopology) requireOwners(t *testing.T, ctx context.Context, selection cephfsmirror.DirectorySelection, owners map[string]string, daemons ...*cephfsmirror.Daemon) cephfsexpect.MirrorOwnersEvaluation {
	t.Helper()
	want := cephfsexpect.MirrorOwners{Selection: selection}
	for _, daemon := range daemons {
		want.Owners = append(want.Owners, daemon.Identity())
	}
	result := f.awaitOwners(t, ctx, want, "public CephFS mirror owners", func(e cephfsexpect.MirrorOwnersEvaluation) bool { return e.Matched })
	for _, daemon := range daemons {
		served := f.servedDirectories(t, ctx, daemon)
		for _, assignment := range result.Observed.Assignments {
			if assignment.InstanceID != owners[assignment.Directory] || (assignment.Owner == daemon.Identity()) != slices.Contains(served, assignment.Directory) {
				t.Fatalf("public assignment %+v disagrees with the native map %v or with daemon %s, which serves %v", assignment, owners, daemon.DaemonName, served)
			}
		}
	}
	return result
}

// requireUnusedOwner selects only what one daemon serves. Both daemons serve
// directories of this mirror, so the totals of the manager look right, but the
// other one serves none of the selected directories.
func (f *mirrorTopology) requireUnusedOwner(t *testing.T, ctx context.Context, first, second *cephfsmirror.Daemon) {
	t.Helper()
	// One of two daemons serves at least two of the four directories, which an
	// expectation of two owners needs.
	busy, other := first, second
	served := f.servedDirectories(t, ctx, busy)
	if len(served) < 2 {
		busy, other = second, first
		served = f.servedDirectories(t, ctx, busy)
	}
	want := cephfsexpect.MirrorOwners{Selection: f.selectDirectories(t, ctx, served...), Owners: []cephfsmirror.DaemonIdentity{busy.Identity(), other.Identity()}}
	f.awaitOwners(t, ctx, want, "owner of unselected directories only", func(e cephfsexpect.MirrorOwnersEvaluation) bool {
		return len(e.Mismatches) == 1 && e.Mismatches[0].Reason == cephfsexpect.MirrorOwnersMismatchUnused && e.Mismatches[0].Target == "daemon "+other.DaemonName
	})
}

// servedDirectories lists the directories in the peer status of one daemon's
// admin socket.
func (f *mirrorTopology) servedDirectories(t *testing.T, ctx context.Context, daemon *cephfsmirror.Daemon) []string {
	t.Helper()
	fsDescription := MultiClusterExecOutput(t, ctx, clusteraccess.ControlContainer(t, f.source), "ceph", "fs", "get", f.sourceName, "--format", "json")
	var filesystem struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(fsDescription, &filesystem); err != nil || filesystem.ID <= 0 {
		t.Fatalf("source filesystem ID: data=%s error=%v", fsDescription, err)
	}
	admin := MultiClusterExecOutput(t, ctx, daemon, "ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "peer", "status", fmt.Sprintf("%s@%d", f.sourceName, filesystem.ID), f.expected.PeerID)
	served, err := CephFSPeerStatusDirectories(admin, f.expected.PeerID)
	if err != nil || len(served) == 0 {
		t.Fatalf("daemon %s serves no native directories: data=%s error=%v", daemon.DaemonName, admin, err)
	}
	return slices.Sorted(maps.Keys(served))
}

// stopOwner returns the instance of the stopped daemon and the evaluated
// takeover by the survivor.
func (f *mirrorTopology) stopOwner(t *testing.T, ctx context.Context, first, survivor *cephfsmirror.Daemon, selection cephfsmirror.DirectorySelection, before map[string]string) (string, cephfsexpect.MirrorOwnersEvaluation) {
	t.Helper()
	// Cross-check admin peer status against the native directory map. The
	// process selected for outage must own real directories before it is stopped.
	stoppedID := ""
	for _, directory := range f.servedDirectories(t, ctx, first) {
		owner := before[directory]
		if owner == "" || (stoppedID != "" && owner != stoppedID) {
			t.Fatalf("admin directory assignments of daemon %s disagree with native MGR map: %v", first.DaemonName, before)
		}
		stoppedID = owner
	}
	stopTimeout := 5 * time.Second
	if err := first.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	owners := f.assignments(t, ctx, 1)
	for directory, owner := range owners {
		if owner == stoppedID {
			t.Fatalf("directory %s still belongs to stopped native daemon %s", directory, stoppedID)
		}
	}
	ownerStopped := f.checkpoint(t, ctx, "owner-stopped")
	// Collect extra observations only after failure. Probing before the
	// checkpoint would change the timing of the outage under investigation.
	defer func() {
		if !t.Failed() {
			return
		}
		probe, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		for _, dir := range f.directories {
			status, err := f.mirror.DirectoryStatus(probe, dir)
			t.Logf("owner-stopped directory=%s source=%d assigned=%s observed=%s last_synced=%+v error=%v", dir, ownerStopped[dir].ID, owners[dir], status.InstanceID, status.LastSyncedSnapshot, err)
		}
		code, r, err := f.destinationClient.Exec(probe, []string{"python3", "/tmp/cephfs-mirror-daemons.py", f.destinationName, "verify", "owner-stopped"}, tcexec.Multiplexed())
		if err != nil {
			t.Logf("destination probe: %v", err)
			return
		}
		data, readErr := io.ReadAll(r)
		t.Logf("destination probe exit=%d read=%v: %s", code, readErr, data)
	}()
	f.waitCheckpoints(t, ctx, ownerStopped, owners, "a")
	CephFSWaitForDaemonSnapshots(t, ctx, f.destinationClient, f.destinationName, "owner-stopped")
	t.Logf("native CephFS mirror owner %s stopped: four directories reassigned to the surviving instance; new snapshots and exact bytes arrived", stoppedID)
	// The manager moved the directories without registering them again, so the
	// selection from before the outage still applies. The stopped member stays
	// in the observation.
	takenOver := f.requireOwners(t, ctx, selection, owners, survivor)
	stopped := slices.IndexFunc(takenOver.Observed.Daemons, func(d cephfsmirror.DaemonObservation) bool { return d.DaemonIdentity == first.Identity() })
	if stopped < 0 || takenOver.Observed.Daemons[stopped].Problem == "" {
		t.Fatalf("the takeover hides the stopped member: %+v", takenOver.Observed.Daemons)
	}
	return stoppedID, takenOver
}

func (f *mirrorTopology) replaceOwner(t *testing.T, ctx context.Context, first, survivor *cephfsmirror.Daemon, takenOver cephfsexpect.MirrorOwnersEvaluation, stoppedID string, rebalance bool) (*cephfsmirror.Daemon, []string) {
	t.Helper()
	if err := first.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if f.mirror.Container != nil || len(f.mirror.Daemons()) != 1 {
		t.Fatal("removing initial daemon did not clear its compatibility handle")
	}
	replacement, err := f.mirror.AddDaemon(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if replacement.GetContainerID() == first.GetContainerID() || f.mirror.Container != nil {
		t.Fatal("replacement reused the removed process or reassigned the legacy handle")
	}
	if rebalance {
		if err := f.mirror.RebalanceDirectories(ctx); err != nil {
			t.Fatal(err)
		}
		t.Log("fixture-controlled CephFS directory rebalance after adding replacement: unregister/release/re-register owned policies while retaining peer and snapshot data")
	}
	owners := f.assignments(t, ctx, 2, stoppedID)
	selection := f.selectDirectories(t, ctx)
	observed := f.requireOwners(t, ctx, selection, owners, replacement, survivor).Observed
	if rebalance {
		// Neither the selection nor the observation from before the rebalance
		// describes the new registrations.
		if _, err := f.mirror.DirectoryAssignments(ctx, takenOver.Observed.Selection); !cephfsmirror.IsObservationGuard(err) {
			t.Fatalf("the selection from before the rebalance was observed: %v", err)
		}
		stale, err := cephfsexpect.MirrorOwners{Selection: selection, Owners: takenOver.Expectation.Owners}.Evaluate(takenOver.Observed)
		if err != nil || len(stale.Mismatches) != len(f.directories) || slices.ContainsFunc(stale.Mismatches, func(m cephfsexpect.MirrorOwnersMismatch) bool {
			return m.Reason != cephfsexpect.MirrorOwnersMismatchRegistration
		}) {
			t.Fatalf("the observation from before the rebalance: %v %v", stale, err)
		}
	}
	// The replacement has the name of the removed process and is not it.
	removed, err := cephfsexpect.MirrorOwners{Selection: selection, Owners: []cephfsmirror.DaemonIdentity{first.Identity(), survivor.Identity()}}.Evaluate(observed)
	if err != nil || first.Identity().DaemonName != replacement.Identity().DaemonName || !slices.ContainsFunc(removed.Mismatches, func(m cephfsexpect.MirrorOwnersMismatch) bool {
		return m.Reason == cephfsexpect.MirrorOwnersMismatchNotMember && m.Target == "daemon "+first.Identity().DaemonName
	}) {
		t.Fatalf("the removed process passes as its replacement: %v %v", removed, err)
	}
	replacementSnapshots := f.checkpoint(t, ctx, "replacement")
	f.waitCheckpoints(t, ctx, replacementSnapshots, owners, "")
	CephFSWaitForDaemonSnapshots(t, ctx, f.destinationClient, f.destinationName, "replacement")
	return replacement, slices.Collect(maps.Values(owners))
}

func (f *mirrorTopology) zeroDaemonOutage(t *testing.T, ctx context.Context, survivor, replacement *cephfsmirror.Daemon, retired []string) *cephfsmirror.Daemon {
	t.Helper()
	// Deliberately remove every process without removing its peer or directory
	// configuration. A later AddDaemon resumes the same link and catches up.
	if err := survivor.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	f.assignments(t, ctx, 1)
	if err := replacement.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.mirror.Daemons()) != 0 {
		t.Fatal("zero-daemon outage retained a process in the inventory")
	}
	allRemoved := f.checkpoint(t, ctx, "all-removed")
	CephFSAssertDaemonSnapshotsAbsent(t, ctx, f.destinationClient, f.destinationName, "all-removed", 10*time.Second)
	currentPeers, err := f.mirror.PeerIDs(ctx)
	if err != nil || !slices.Equal(currentPeers, []string{f.expected.PeerID}) {
		t.Fatalf("daemon replacement changed owned peer: peers=%v error=%v", currentPeers, err)
	}
	resumed, err := f.mirror.AddDaemon(ctx, "c")
	if err != nil {
		t.Fatal(err)
	}
	owners := f.assignments(t, ctx, 1, retired...)
	f.waitCheckpoints(t, ctx, allRemoved, owners, "")
	CephFSWaitForDaemonSnapshots(t, ctx, f.destinationClient, f.destinationName, "all-removed")
	CephFSWaitForDaemonSnapshots(t, ctx, f.destinationClient, f.destinationName, "initial")
	t.Log("CephFS mirror daemon topology 2→1→2→1→0→1: shared auth/peer retained, native assignments converged, zero-instance backlog caught up, initial snapshot bytes preserved")
	return resumed
}

func (f *mirrorTopology) isolatePeer(t *testing.T, ctx context.Context, resumed *cephfsmirror.Daemon) {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := docker.Close(); err != nil {
			t.Error(err)
		}
	})
	before, err := docker.ContainerInspect(ctx, resumed.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	local := before.Container.NetworkSettings.Networks[StaticFacts(f.source).NetworkName]
	peer := before.Container.NetworkSettings.Networks[StaticFacts(f.destination).NetworkName]
	if local == nil || peer == nil || !local.IPAddress.IsValid() || !peer.IPAddress.IsValid() || !before.Container.State.Running || before.Container.State.Pid <= 0 {
		t.Fatal("resumed mirror process and both source/destination endpoints are not live")
	}
	beforeOwners := f.assignments(t, ctx, 1)
	link, err := resumed.InterruptPeerLink(ctx)
	if link != nil {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
			defer cleanupCancel()
			if err := link.Restore(cleanupCtx); err != nil {
				t.Errorf("restore CephFS destination endpoint: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if link.NetworkName != StaticFacts(f.destination).NetworkName || link.OriginalAddress != peer.IPAddress {
		t.Fatal("interruption did not identify the original destination-only endpoint")
	}
	isolated, err := docker.ContainerInspect(ctx, resumed.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	kept := isolated.Container.NetworkSettings.Networks[StaticFacts(f.source).NetworkName]
	if isolated.Container.NetworkSettings.Networks[StaticFacts(f.destination).NetworkName] != nil || kept == nil || kept.IPAddress != local.IPAddress || !slices.Equal(kept.Aliases, local.Aliases) || !isolated.Container.State.Running || isolated.Container.State.Pid != before.Container.State.Pid {
		t.Fatal("peer cut did not preserve the original source endpoint and same running process")
	}
	peerIsolated := f.checkpoint(t, ctx, "peer-isolated")
	CephFSAssertDaemonSnapshotsAbsent(t, ctx, f.destinationClient, f.destinationName, "peer-isolated", 10*time.Second)
	if current, err := f.mirror.PeerIDs(ctx); err != nil || !slices.Equal(current, []string{f.expected.PeerID}) {
		t.Fatalf("peer-only isolation changed filesystem policy: peers=%v error=%v", current, err)
	}
	afterOwners := f.assignments(t, ctx, 1)
	for directory, owner := range beforeOwners {
		if afterOwners[directory] != owner {
			t.Fatalf("peer-only cut changed native assignment for %s: before=%s after=%s", directory, owner, afterOwners[directory])
		}
	}
	if err := link.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := link.Restore(ctx); err != nil {
		t.Fatalf("CephFS endpoint restore was not idempotent: %v", err)
	}
	restored, err := docker.ContainerInspect(ctx, resumed.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	restoredPeer := restored.Container.NetworkSettings.Networks[StaticFacts(f.destination).NetworkName]
	restoredSource := restored.Container.NetworkSettings.Networks[StaticFacts(f.source).NetworkName]
	if restoredPeer == nil || restoredPeer.IPAddress != peer.IPAddress || !slices.Equal(restoredPeer.Aliases, peer.Aliases) || restoredPeer.GwPriority != peer.GwPriority || restoredSource == nil || restoredSource.IPAddress != local.IPAddress || !restored.Container.State.Running || restored.Container.State.Pid != before.Container.State.Pid {
		t.Fatal("peer restoration changed endpoint IP/aliases/priority, source endpoint, or mirror PID")
	}
	f.waitCheckpoints(t, ctx, peerIsolated, beforeOwners, "")
	CephFSWaitForDaemonSnapshots(t, ctx, f.destinationClient, f.destinationName, "peer-isolated")
	t.Log("CephFS peer bridge interruption: process, source assignment and shared peer remained; remote snapshots stayed absent during isolation and exact bytes caught up after restoring the same endpoint")
}

// Retired lists instance IDs of processes that have already been removed or
// restarted. The manager can keep reporting such an instance until it notices
// the loss, and a replacement can leave the instance count unchanged; without
// this, a stale map with the expected count would satisfy the wait.
func CephFSWaitForMirrorDaemonAssignments(t *testing.T, ctx context.Context, source *ceph.Container, filesystem, peerID string, directories []string, daemonCount int, retired ...string) map[string]string {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	last := ""
	for {
		owners, detail, err := cephFSObserveMirrorDaemonAssignments(waitCtx, source, filesystem, peerID, directories, daemonCount)
		for _, owner := range owners {
			if err == nil && slices.Contains(retired, owner) {
				err = fmt.Errorf("native map still reports retired instance %s", owner)
			}
		}
		last = detail
		if err == nil {
			t.Logf("native CephFS mirror assignments (%d instances): %s", daemonCount, detail)
			return owners
		}
		last += " error=" + err.Error()
		select {
		case <-waitCtx.Done():
			t.Fatalf("native CephFS mirror assignments did not converge: %s", last)
		case <-time.After(time.Second):
		}
	}
}

func cephFSObserveMirrorDaemonAssignments(ctx context.Context, source *ceph.Container, filesystem, peerID string, directories []string, daemonCount int) (map[string]string, string, error) {
	distributionData, err := source.Ceph(ctx, "fs", "snapshot", "mirror", "show", "distribution", filesystem)
	if err != nil {
		return nil, "", err
	}
	var distribution struct {
		Mapping map[string]string `json:"mapping"`
	}
	if err := json.Unmarshal(distributionData, &distribution); err != nil {
		return nil, string(distributionData), err
	}
	if len(distribution.Mapping) != daemonCount {
		return nil, string(distributionData), fmt.Errorf("native instance count=%d want=%d", len(distribution.Mapping), daemonCount)
	}
	for id, summary := range distribution.Mapping {
		count, err := strconv.Atoi(strings.TrimSuffix(summary, " directories"))
		if id == "" || err != nil || count <= 0 {
			return nil, string(distributionData), fmt.Errorf("instance %q has no positive assignment: %q", id, summary)
		}
	}
	owners := make(map[string]string, len(directories))
	for _, directory := range directories {
		data, err := source.Ceph(ctx, "fs", "snapshot", "mirror", "dirmap", filesystem, directory)
		if err != nil {
			return nil, string(distributionData), err
		}
		var mapping struct {
			State      string `json:"state"`
			InstanceID string `json:"instance_id"`
		}
		if err := json.Unmarshal(data, &mapping); err != nil {
			return nil, string(data), err
		}
		if _, exists := distribution.Mapping[mapping.InstanceID]; mapping.State != "mapped" || !exists {
			return nil, string(data), fmt.Errorf("directory %s is not mapped to a current native instance", directory)
		}
		owners[directory] = mapping.InstanceID
	}
	statusData, err := source.Ceph(ctx, "fs", "snapshot", "mirror", "daemon", "status")
	if err != nil {
		return nil, string(distributionData), err
	}
	var statuses []struct {
		DaemonID    uint64 `json:"daemon_id"`
		Filesystems []struct {
			Name  string `json:"name"`
			Peers []struct {
				UUID string `json:"uuid"`
			} `json:"peers"`
		} `json:"filesystems"`
	}
	if err := json.Unmarshal(statusData, &statuses); err != nil {
		return nil, string(statusData), err
	}
	registered := make(map[string]bool)
	for _, status := range statuses {
		id := strconv.FormatUint(status.DaemonID, 10)
		for _, fs := range status.Filesystems {
			if fs.Name != filesystem {
				continue
			}
			for _, peer := range fs.Peers {
				if peer.UUID == peerID {
					registered[id] = true
				}
			}
		}
	}
	// Daemon service sessions and per-filesystem watchers use separate RADOS
	// GIDs. Directory mappings above refer to watchers; service status only
	// proves shared peer discovery and may retain a stopped service briefly.
	if len(registered) < daemonCount {
		return nil, string(statusData), fmt.Errorf("registered native services with shared peer=%d want at least=%d", len(registered), daemonCount)
	}
	return owners, string(distributionData), nil
}

// Keep the last completed observation of each directory even when a later
// mount, read or shutdown stalls. Only one complete probe can prove delivery.
type daemonSnapshotEvidence struct {
	attempt   int
	completed map[string]string
	lastProbe string
	lastError error
}

func (e *daemonSnapshotEvidence) observe(report supervised.Report, err error) bool {
	e.attempt++
	e.lastError = err
	if err != nil {
		return false
	}
	e.lastProbe = fmt.Sprintf("attempt %d exit=%d timeout=%t stdout=%q stderr=%q", e.attempt, report.ExitCode, report.TimedOut, report.Stdout, report.Stderr)
	if e.completed == nil {
		e.completed = make(map[string]string)
	}
	directories := mirrorTopologyDirectories()
	matched := make(map[string]bool)
	valid := true
	for line := range strings.SplitSeq(string(report.Stdout), "\n") {
		dir, result, ok := strings.Cut(line, " ")
		if !ok || !slices.Contains(directories, dir) || result == "reading" {
			continue
		}
		e.completed[dir] = fmt.Sprintf("attempt %d: %s", e.attempt, result)
		valid = valid && result == "matched" && !matched[dir]
		matched[dir] = true
	}
	return valid && !report.TimedOut && !report.StdoutTruncated && report.ExitCode == 0 && len(matched) == len(directories)
}

func CephFSWaitForDaemonSnapshots(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, snapshot string) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	var evidence daemonSnapshotEvidence
	for {
		// A supervised timeout returns the progress flushed before a stalled
		// read. Docker Exec alone discards its output on cancellation.
		report, err := supervised.RunWithExecCushion(waitCtx, client, "verify CephFS mirror snapshots", 45*time.Second, 2*time.Second, 4096, 4096,
			"python3", "/tmp/cephfs-mirror-daemons.py", filesystem, "verify", snapshot)
		if _, unconfirmed := supervised.Unconfirmed(err); unconfirmed {
			t.Fatalf("cannot confirm snapshot probe stopped: %v; last completed per directory=%v", err, evidence.completed)
		}
		if evidence.observe(report, err) {
			return
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("CephFS daemon snapshot %s did not deliver four directories' exact bytes: %v after %d attempts; last completed per directory=%v; last probe=%s; exec=%v",
				snapshot, waitCtx.Err(), evidence.attempt, evidence.completed, evidence.lastProbe, evidence.lastError)
		case <-time.After(time.Second):
		}
	}
}

func CephFSAssertDaemonSnapshotsAbsent(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, snapshot string, duration time.Duration) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for {
		MultiClusterExecOutput(t, ctx, client, "python3", "/tmp/cephfs-mirror-daemons.py", filesystem, "absent", snapshot)
		if time.Now().After(deadline) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("check CephFS zero-daemon outage: %v", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

const CephFSMirrorDaemonScript = `import cephfs
import json
import os
import sys

filesystem, phase, *args = sys.argv[1:]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
if phase == 'verify':
    print('mounting', flush=True)
fs.mount(filesystem_name=filesystem.encode())
directories = ['/daemon-a', '/daemon-b', '/daemon-c', '/daemon-d']
def payload(directory):
    return (snapshot + ':' + directory + ':').encode() * 1024 + bytes(range(256))
try:
    if phase == 'snapshot-checkpoint':
        root, name = args
        assert root.startswith('/') and '\x00' not in root, 'invalid snapshot root'
        assert name and name not in ('.', '..') and '/' not in name and '\x00' not in name, 'invalid snapshot name'
        snapshot_path = root.rstrip('/') + '/.snap/' + name
        info = fs.snap_info(snapshot_path)
        snapshot_id = info['id']
        assert type(snapshot_id) is int and 1 <= snapshot_id <= 18446744073709551613, 'invalid source snapshot ID'
        print(json.dumps({'id': snapshot_id, 'name': name}, sort_keys=True))
    else:
        snapshot, = args
        failures = []
        for directory in directories:
            root = directory.encode()
            path = root + b'/.snap/' + snapshot.encode()
            if phase == 'checkpoint':
                try:
                    fs.mkdir(root, 0o755)
                except cephfs.ObjectExists:
                    pass
                fd = fs.open(root + b'/payload', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o640)
                try:
                    data = payload(directory)
                    assert fs.write(fd, data, 0) == len(data)
                    fs.fsync(fd, False)
                finally:
                    fs.close(fd)
                fs.sync_fs()
                fs.mkdir(path, 0o755)
            elif phase == 'verify':
                print(directory, 'reading', flush=True)
                try:
                    fd = fs.open(path + b'/payload', os.O_RDONLY)
                    try:
                        expected = payload(directory)
                        actual = bytearray()
                        while len(actual) <= len(expected):
                            chunk = fs.read(fd, len(actual), len(expected) + 1 - len(actual))
                            if not chunk:
                                break
                            actual.extend(chunk)
                    finally:
                        fs.close(fd)
                    result = 'matched'
                    if actual != expected:
                        offset = next((i for i, pair in enumerate(zip(actual, expected)) if pair[0] != pair[1]), min(len(actual), len(expected)))
                        result = 'byte mismatch at %d (expected %d bytes, read %d)' % (offset, len(expected), len(actual))
                except cephfs.ObjectNotFound:
                    try:
                        fs.stat(path)
                        result = 'missing payload'
                    except cephfs.ObjectNotFound:
                        result = 'missing snapshot'
                    except cephfs.Error as error:
                        result = 'missing payload, snapshot stat failed: ' + str(error)
                except cephfs.Error as error:
                    result = 'read failed: ' + str(error)
                print(directory, result, flush=True)
                if result != 'matched':
                    failures.append(directory)
            elif phase == 'absent':
                try:
                    fs.stat(path)
                except cephfs.ObjectNotFound:
                    continue
                raise AssertionError('unexpected snapshot while every mirror process removed: ' + directory)
            else:
                raise AssertionError('unknown phase: ' + phase)
        if failures:
            raise AssertionError('missing or wrong payloads: ' + repr(failures))
        print(phase + ' ' + snapshot + ': four directory snapshots checked', flush=True)
finally:
    fs.shutdown()
`
