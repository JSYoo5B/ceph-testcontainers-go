package rbd_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// TestMultiClusterRBDMirrorPeerPathCut cuts one path of an RBD snapshot mirror: the
// source OSD's packets to the destination's rbd-mirror daemon. The daemon
// cannot copy a new mirror snapshot while the source client writes and reads
// through the same OSD; after the cut is restored the snapshot arrives.
func TestMultiClusterRBDMirrorPeerPathCut(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge") {
		t.Run(mode.Name, testRBDMirrorPeerPathCut)
	}
}

func testRBDMirrorPeerPathCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	netem := harness.NetemImage(t)
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	const pool = "tc-rbd-path"
	const image = pool + "/cut"
	for _, cluster := range []*ceph.Container{source, destination} {
		if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rbd", PGNum: 1}); err != nil {
			t.Fatal(err)
		}
		if err := rbd.InitPool(ctx, cluster, pool); err != nil {
			t.Fatal(err)
		}
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mirror, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux), rbdmirror.WithConfig(rbdmirror.Config{Source: source, Destination: destination, Pool: pool}))
	if mirror != nil {
		cleanupRBDMirror(t, mirror, time.Minute)
	}
	if err != nil {
		t.Fatal(err)
	}
	before := harness.RBDMultiClusterPayload(4<<20, 17)
	if err := sourceClient.CopyToContainer(ctx, before, "/tmp/rbd-path-seed", 0o600); err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "import", "/tmp/rbd-path-seed", image, "--object-size", "1M", "--image-feature", "layering,exclusive-lock", "--no-progress")
	if err := mirror.EnableImage(ctx, "cut"); err != nil {
		t.Fatal(err)
	}
	harness.RBDMultiClusterWaitMirror(t, ctx, destinationClient, image, before)

	daemon := mirror.Daemons()[0]
	inspect, err := daemon.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := inspect.NetworkSettings.Networks[harness.StaticFacts(source).NetworkName]
	if endpoint == nil || !endpoint.IPAddress.IsValid() {
		t.Fatalf("daemon %s has no endpoint on %s", daemon.DaemonName, harness.StaticFacts(source).NetworkName)
	}
	peer := endpoint.IPAddress
	osd := clusteraccess.OSDs(t, source)[0]
	// The status reports the local snapshot a little after its bytes arrive.
	synced, err := harness.Observe(ctx, time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (rbdMirrorProgress, bool, error) {
		progress, err := rbdMirrorImageProgress(probeCtx, mirror, "cut", true)
		return progress, err == nil && progress.Remote != 0 && progress.Local == progress.Remote, err
	})
	if err != nil {
		t.Fatalf("the first snapshot is not reported in sync: %v, %v", synced.Value, err)
	}
	baseline := synced.Value

	// osd.0 drops every packet it sends to the daemon's address on the
	// source network, and only those: the daemon's requests reach the OSD,
	// its replies do not.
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
	after := append([]byte{}, before...)
	patch := harness.RBDMultiClusterPayload(1<<20, 99)
	copy(after[2<<20:], patch)
	// The source client writes and snapshots through the same OSD.
	harness.RBDMultiClusterWriteRange(t, ctx, sourceClient, image, uint64(len(before)), 2<<20, patch)
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "mirror", "image", "snapshot", image)
	// For 30 s the daemon stays up, but neither sees the new remote snapshot
	// nor copies anything. The mirror status is the last one that the daemon
	// stored, so the process itself must run and answer at every sample.
	var samples int
	var during rbdMirrorProgress
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Second) {
		if err := rbdMirrorDaemonAnswers(ctx, daemon, inspect.State.StartedAt); err != nil {
			t.Fatalf("rbd-mirror %s during the cut: %v", daemon.DaemonName, err)
		}
		during = rbdMirrorSnapshotProgress(t, ctx, mirror, "cut")
		if during.State != "up+replaying" || during.Remote != baseline.Remote || during.Local != baseline.Local {
			t.Fatalf("the cut daemon advanced: %v, before %v", during, baseline)
		}
		samples++
	}
	harness.VerifyRBDBytes(t, ctx, destinationClient, image, before)
	harness.VerifyRBDBytes(t, ctx, sourceClient, image, after)
	cut, err := lease.Status(ctx)
	if err != nil || !cut.Applied || cut.Drops == 0 {
		t.Fatalf("netem status during the cut: %+v, %v", cut, err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}

	restored := time.Now()
	harness.RBDMultiClusterWaitMirror(t, ctx, destinationClient, image, after)
	took := time.Since(restored)
	reported, err := harness.Observe(ctx, time.Minute, 30*time.Second, time.Second, func(probeCtx context.Context) (rbdMirrorProgress, bool, error) {
		progress, err := rbdMirrorImageProgress(probeCtx, mirror, "cut", false)
		return progress, err == nil && progress.Remote > baseline.Remote && progress.Local == progress.Remote, err
	})
	if err != nil {
		t.Fatalf("the new snapshot is not reported in sync: %v, %v", reported.Value, err)
	}
	final := reported.Value
	copied, err := final.copied(baseline.rbdMirrorSnapshotBytes, int64(len(before)), harness.CapabilitySupported(t, ctx, source, harness.CapabilityRBDMirrorLastSnapshotBytes))
	if err != nil || final.Remote <= baseline.Remote || final.Local != final.Remote || copied != int64(len(patch)) {
		t.Fatalf("after the restore: %v, before %v, %d bytes copied, %v; want the new snapshot in sync with %d bytes copied", final, baseline, copied, err, len(patch))
	}
	t.Logf("RBD_MIRROR_PATH_RECEIPT osd.%d dropped %d packets to rbd-mirror %s (%s) on the source network; in %d samples over 30 s the daemon ran and answered on its admin socket and its status stayed %s at remote/local snapshot %d while the source client wrote and snapshotted through osd.%d; the destination kept the old bytes; %s after the restore the snapshot of %d arrived, %d bytes copied",
		osd.ID, cut.Drops, daemon.DaemonName, peer, samples, during.State, during.Remote, osd.ID, took.Round(time.Second), final.Remote, copied)
}

// rbdMirrorDaemonAnswers requires that the process started at startedAt runs
// and answers on its admin socket.
func rbdMirrorDaemonAnswers(ctx context.Context, daemon *rbdmirror.Daemon, startedAt string) error {
	state, err := daemon.State(ctx)
	if err != nil {
		return err
	}
	if !state.Running || state.StartedAt != startedAt {
		return fmt.Errorf("container %s since %s, want it running since %s", state.Status, state.StartedAt, startedAt)
	}
	code, out, err := harness.RBDMultiClusterExec(ctx, daemon, "ceph", "--admin-daemon", "/tmp/rbd-mirror.asok", "version")
	if err != nil || code != 0 || !strings.Contains(string(out), `"version"`) {
		return fmt.Errorf("admin socket version: exit %d, %v: %s", code, err, out)
	}
	return nil
}

// rbdMirrorProgress is the snapshot progress that a destination image's
// mirror status description carries.
type rbdMirrorProgress struct {
	rbdMirrorSnapshotBytes
	State       string
	Remote      int64  `json:"remote_snapshot_timestamp"`
	Local       int64  `json:"local_snapshot_timestamp"`
	ReplayState string `json:"replay_state"`
}

func (p rbdMirrorProgress) String() string {
	return fmt.Sprintf("%s %s remote=%d local=%d %v", p.State, p.ReplayState, p.Remote, p.Local, p.rbdMirrorSnapshotBytes)
}

// rbdMirrorSnapshotProgress reads the destination's mirror status of image
// and decodes the JSON after "replaying, " in its description.
func rbdMirrorSnapshotProgress(t *testing.T, ctx context.Context, mirror *rbdmirror.Container, image string) rbdMirrorProgress {
	t.Helper()
	progress, err := rbdMirrorImageProgress(ctx, mirror, image, false)
	if err != nil {
		t.Fatal(err)
	}
	return progress
}

// rbdMirrorImageProgress is rbdMirrorSnapshotProgress that returns its error.
func rbdMirrorImageProgress(ctx context.Context, mirror *rbdmirror.Container, image string, initial bool) (rbdMirrorProgress, error) {
	status, err := mirror.ImageStatus(ctx, image)
	if err != nil {
		return rbdMirrorProgress{}, fmt.Errorf("mirror status of %s: %w", image, err)
	}
	// Quincy can publish the first status after the destination bytes arrive.
	// Only the bounded baseline observation may wait for that publication.
	if initial && status.State == "down+unknown" && status.Description == "status not found" && status.LastUpdate == "" {
		return rbdMirrorProgress{State: status.State}, nil
	}
	_, detail, ok := strings.Cut(status.Description, ", ")
	var progress rbdMirrorProgress
	if !ok || json.Unmarshal([]byte(detail), &progress) != nil {
		return rbdMirrorProgress{}, fmt.Errorf("mirror status of %s has no snapshot progress: %q", image, status.Description)
	}
	progress.State = status.State
	return progress, nil
}
