package cephfs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// TestMultiClusterCephFSMirrorPeerPathCut cuts one path of a CephFS snapshot mirror: the
// source OSD's packets to the cephfs-mirror daemon. The daemon sees a new
// snapshot through the MDS but cannot copy it while the source client writes,
// snapshots and reads through the same OSD and MDS; after the cut is restored
// the snapshot arrives.
func TestMultiClusterCephFSMirrorPeerPathCut(t *testing.T) {
	testgate.Docker(t)
	harness.NeedsCeph(t, "per-peer cephfs-mirror counters", "18.2.4")
	for _, mode := range harness.NetworkModes(t, "bridge") {
		t.Run(mode.Name, testCephFSMirrorPeerPathCut)
	}
}

func testCephFSMirrorPeerPathCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	netem := harness.NetemImage(t)
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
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
	const script = "/tmp/cephfs-intercluster.py"
	for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
		if err := client.CopyToContainer(ctx, []byte(harness.CephFSInterClusterScript), script, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fsCommand := func(client testcontainers.Container, filesystem string, args ...string) {
		t.Helper()
		harness.MultiClusterExecOutput(t, ctx, client, append([]string{"python3", script, filesystem}, args...)...)
	}
	// archive captures a source snapshot with the source client and hands it
	// to the destination client, which compares it with the mirrored copy.
	archive := func(name string) {
		t.Helper()
		path := "/tmp/cephfs-path-" + name + ".json"
		fsCommand(sourceClient, sourceFS.FilesystemName, "archive", "/federation/.snap/"+name, path)
		if err := destinationClient.CopyToContainer(ctx, harness.MultiClusterReadFile(t, ctx, sourceClient, path), path, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	verify := func(name string) {
		t.Helper()
		fsCommand(destinationClient, destinationFS.FilesystemName, harness.CephFSVerifyMirror(t, ctx, source, name, "/tmp/cephfs-path-"+name+".json")...)
	}

	fsCommand(sourceClient, sourceFS.FilesystemName, "seed")
	first := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, script, "/federation", "backup-1")
	archive("backup-1")
	mirror, err := cephfsmirror.Run(ctx, harness.NativeMirrorImage(t, "cephfs", harness.StaticFacts(source).Images.CephFS), cephfsmirror.WithConfig(cephfsmirror.Config{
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
					t.Error(err)
				}
			})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	peers, err := mirror.PeerIDs(ctx)
	if err != nil || len(peers) != 1 {
		t.Fatalf("mirror peers: %v, %v; want one", peers, err)
	}
	expected.PeerID = peers[0]
	harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, script, expected, "/federation", first)
	cephFSWaitForRemoteSnapshot(t, ctx, destinationClient, destinationFS.FilesystemName, "backup-1", true)
	verify("backup-1")
	daemon := mirror.Daemons()[0]
	synced, err := harness.Observe(ctx, time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (cephFSMirrorReplay, bool, error) {
		replay, err := cephFSMirrorPeerReplay(probeCtx, daemon, expected)
		return replay, err == nil && replay.State == "idle" && replay.Last == first, err
	})
	if err != nil {
		t.Fatalf("the daemon does not report %s synced: %+v, %v", first.Name, synced.Value, err)
	}
	baseline := synced.Value
	t.Logf("native peer status before the cut: %s", baseline.Native)
	reportsBytes := harness.CapabilitySupported(t, ctx, source, harness.CapabilityCephFSMirrorSnapshotBytes)
	before := readCephFSPeerCounters(t, ctx, daemon, expected)

	peer := cephFSMirrorDaemonAddress(t, ctx, daemon, harness.StaticFacts(source).NetworkName)
	osd := clusteraccess.OSDs(t, source)[0]
	// osd.0 drops every packet it sends to the daemon's address on the
	// source network, and only those: the daemon's requests reach the OSD,
	// its replies do not. The source MON and MDS still reach the daemon.
	lease, err := fault.ApplyNetworkProfile(ctx, source, osd.Container, fault.NetworkProfile{HelperImage: netem, Plane: ceph.PublicNetworkPlane, Peer: peer, Loss: 100})
	if lease != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := lease.Restore(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	cutAt := time.Now()
	// The source client writes a new file and snapshots it through the same
	// OSD and MDS, and reads the snapshot back.
	fsCommand(sourceClient, sourceFS.FilesystemName, "membership-checkpoint", "path-cut", "backup-2")
	second := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, script, "/federation", "backup-2")
	archive("backup-2")
	// For 30 s the daemon does not finish a sync: backup-1 stays its last
	// synced snapshot and the destination has no backup-2. The MGR's mapping
	// of the directory is recorded as it is.
	var samples int
	var during cephFSMirrorReplay
	var stalled cephfsmirror.PeerCounters
	mappings := map[string]time.Duration{}
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Second) {
		during, err = cephFSMirrorPeerReplay(ctx, daemon, expected)
		if err != nil {
			t.Fatalf("peer status during the cut: %v", err)
		}
		if during.Last != first || during.Synced != baseline.Synced {
			t.Fatalf("the cut daemon advanced: %+v, before %+v", during, baseline)
		}
		if stalled.StartedAt == "" && during.State == "syncing" && during.Current == second {
			stalled = readCephFSPeerCounters(t, ctx, daemon, expected)
		}
		mapping := cephFSMirrorDirmap(t, ctx, source, sourceFS.FilesystemName)
		if _, seen := mappings[mapping]; !seen {
			mappings[mapping] = time.Since(cutAt).Round(time.Second)
		}
		cephFSAssertSnapshotRemainsAbsent(t, ctx, destinationClient, destinationFS.FilesystemName, "backup-2", 0)
		t.Logf("during the cut: daemon %s, syncing %q/%d (%s), last synced %s, %d synced; MGR dirmap %s", during.State, during.Current.Name, during.Current.ID, during.CurrentField, during.Last.Name, during.Synced, mapping)
		samples++
	}
	// Both native spellings must identify the exact snapshot blocked on the
	// source OSD. A syncing state alone does not establish this identity.
	if during.State != "syncing" || during.Current != second {
		t.Fatalf("the cut daemon is not syncing %s: %+v", second.Name, during)
	}
	verify("backup-1")
	if stalled.StartedAt != before.StartedAt || stalled.SessionAddress != before.SessionAddress || stalled.SnapshotsSynced != before.SnapshotsSynced || stalled.SyncFailures < before.SyncFailures {
		t.Fatalf("unexpected peer progress during cut: before %+v, during %+v", before, stalled)
	}
	if stalled.SyncFailures == before.SyncFailures {
		t.Log("delayed checkpoint without a recorded sync failure")
	} else {
		t.Logf("peer recorded %d sync failures during the delay", stalled.SyncFailures-before.SyncFailures)
	}
	cut, err := lease.Status(ctx)
	if err != nil || !cut.Applied || cut.Drops == 0 {
		t.Fatalf("netem status during the cut: %+v, %v", cut, err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}

	restored := time.Now()
	arrived, err := harness.Observe(ctx, 5*time.Minute, time.Minute, time.Second, func(probeCtx context.Context) (string, bool, error) {
		code, reader, err := destinationClient.Exec(probeCtx, []string{"python3", script, destinationFS.FilesystemName, "snapshot-state", "backup-2", "present"}, tcexec.Multiplexed())
		if err != nil {
			return "", false, err
		}
		out, _ := io.ReadAll(reader)
		return string(out), code == 0, nil
	})
	if err != nil {
		t.Fatalf("%s did not arrive on the destination: %v, last %s", second.Name, err, arrived.Value)
	}
	took := time.Since(restored).Round(time.Second)
	verify("backup-2")
	verify("backup-1")
	// The peer status reports the snapshot a little after it arrives.
	reported, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (cephFSMirrorReplay, bool, error) {
		replay, err := cephFSMirrorPeerReplay(probeCtx, daemon, expected)
		return replay, err == nil && replay.State == "idle" && replay.Last == second, err
	})
	if err != nil {
		t.Fatalf("%s is not reported synced: %+v, %v", second.Name, reported.Value, err)
	}
	final := reported.Value

	t.Logf("native peer status after the restore: %s", final.Native)
	byteReport, err := final.pathCutBytes(baseline, reportsBytes)
	if final.Synced != baseline.Synced+1 || err != nil {
		t.Fatalf("after the restore: %+v (sync_bytes %s), before %+v; want one more snapshot synced with %d bytes copied: %v", final, final.LastBytes, baseline, cephFSPathCutBytes, err)
	}
	remapped, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (string, bool, error) {
		mapping, err := cephFSMirrorDirmapState(probeCtx, source, sourceFS.FilesystemName)
		return mapping, err == nil && mapping == "mapped", err
	})
	if err != nil {
		t.Fatalf("the MGR does not map /federation again: %s, %v", remapped.Value, err)
	}
	// A delayed watcher can be blocklisted even after the copy succeeds.
	// Wait for an active assignment before sampling a potentially new session.
	if _, err := mirror.WaitDirectoryReady(ctx, "/federation"); err != nil {
		t.Fatal(err)
	}
	recovered := readCephFSPeerCounters(t, ctx, daemon, expected)
	if recovered.SessionAddress == before.SessionAddress {
		checkCephFSPeerProgress(t, before, recovered)
		// One directory and one new file. Only a continuous session has
		// a comparable cumulative byte count across the cut.
		if len(final.LastBytes) == 0 && recovered.SyncBytes-before.SyncBytes != cephFSPathCutBytes {
			t.Fatalf("peer sync_bytes advanced from %d to %d, want %d more", before.SyncBytes, recovered.SyncBytes, cephFSPathCutBytes)
		}
	} else {
		t.Log("watcher replaced during the cut, starting a new peer baseline")
		fsCommand(sourceClient, sourceFS.FilesystemName, "membership-checkpoint", "recovered", "backup-3")
		third := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, script, "/federation", "backup-3")
		archive("backup-3")
		harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, script, expected, "/federation", third)
		verify("backup-3")
		checkCephFSPeerProgress(t, recovered, readCephFSPeerCounters(t, ctx, daemon, expected))
	}
	t.Logf("CEPHFS_MIRROR_PATH_RECEIPT osd.%d dropped %d packets to cephfs-mirror %s (%s) on the source network, the MDS path left intact; for %d samples over 30 s the daemon stayed %s on %s/%d with last synced %s/%d (%d synced) while the source client wrote, snapshotted and read %s through osd.%d and the MDS; MGR dirmap states after the cut %v; the destination had no %s; %s after the restore it arrived with the new bytes, the daemon reported it synced (%d synced, sync_bytes %s) and the MGR mapped /federation again",
		osd.ID, cut.Drops, daemon.DaemonName, peer, samples, during.State, second.Name, second.ID, first.Name, first.ID, baseline.Synced, second.Name, osd.ID, mappings, second.Name, took, final.Synced, byteReport)
}

// cephFSPathCutBytes is the size of the file that membership-checkpoint
// writes for the label path-cut: "new bytes while path-cut\n" 2048 times.
const cephFSPathCutBytes = 25 * 2048

// cephFSMirrorDaemonAddress returns daemon's address on network.
func cephFSMirrorDaemonAddress(t *testing.T, ctx context.Context, daemon *cephfsmirror.Daemon, network string) netip.Addr {
	t.Helper()
	inspect, err := daemon.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := inspect.NetworkSettings.Networks[network]
	if endpoint == nil || !endpoint.IPAddress.IsValid() {
		t.Fatalf("daemon %s has no endpoint on %s", daemon.DaemonName, network)
	}
	return endpoint.IPAddress
}

// cephFSMirrorPeerReplay reads the daemon's peer status for /federation
// through its admin socket.
func cephFSMirrorPeerReplay(ctx context.Context, daemon *cephfsmirror.Daemon, identity cephfsmirror.DirectoryStatus) (cephFSMirrorReplay, error) {
	code, reader, err := daemon.Exec(ctx, []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "peer", "status", fmt.Sprintf("%s@%d", identity.SourceFilesystem, identity.SourceFilesystemID), identity.PeerID}, tcexec.Multiplexed())
	if err != nil {
		return cephFSMirrorReplay{}, err
	}
	out, err := io.ReadAll(reader)
	if err != nil || code != 0 {
		return cephFSMirrorReplay{}, fmt.Errorf("peer status: exit %d: %s, %v", code, out, err)
	}
	return parseCephFSMirrorPeerReplay(out, identity.PeerID)
}

// cephFSMirrorDirmapState reads the MGR mirroring module's mapping state of
// /federation.
func cephFSMirrorDirmapState(ctx context.Context, cluster *ceph.Container, filesystem string) (string, error) {
	out, err := cluster.Ceph(ctx, "fs", "snapshot", "mirror", "dirmap", filesystem, "/federation")
	if err != nil {
		return "", err
	}
	var dirmap struct {
		State *string `json:"state"`
	}
	if err := json.Unmarshal(out, &dirmap); err != nil {
		return "", fmt.Errorf("decode dirmap %s: %w", out, err)
	}
	if dirmap.State == nil {
		// v20.2.4 reports null for an unassociated directory.
		return "unassociated", nil
	}
	return *dirmap.State, nil
}

func cephFSMirrorDirmap(t *testing.T, ctx context.Context, cluster *ceph.Container, filesystem string) string {
	t.Helper()
	state, err := cephFSMirrorDirmapState(ctx, cluster, filesystem)
	if err != nil {
		t.Fatal(err)
	}
	return state
}
