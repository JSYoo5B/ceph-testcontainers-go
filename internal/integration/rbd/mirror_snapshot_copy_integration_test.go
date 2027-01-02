package rbd_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	rbdexpect "github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
)

// rbdNativeSnapshot is one row of rbd snap ls --all, read by the test itself.
type rbdNativeSnapshot struct {
	ID        uint64 `json:"id"`
	Namespace struct {
		Type     string `json:"type"`
		State    string `json:"state"`
		Complete *bool  `json:"complete"`
		UUID     string `json:"primary_mirror_uuid"`
		SourceID uint64 `json:"primary_snap_id"`
		Copied   uint64 `json:"last_copied_object_number"`
	} `json:"namespace"`
}

func rbdNativeSnapshots(t *testing.T, ctx context.Context, client testcontainers.Container, image string) []rbdNativeSnapshot {
	t.Helper()
	var rows []rbdNativeSnapshot
	if err := json.Unmarshal(harness.RBDOutput(t, ctx, client, "snap", "ls", image, "--all", "--format", "json"), &rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

// rbdStaleObjects reads image through client and returns the objects that still
// hold before instead of after. Any other content fails the test.
func rbdStaleObjects(t *testing.T, ctx context.Context, client testcontainers.Container, image string, objectSize int, before, after []byte) []int {
	t.Helper()
	const path = "/tmp/rbd-stale"
	harness.ExecCommand(t, ctx, client, "rm", "-f", path)
	harness.ExecCommand(t, ctx, client, "rbd", "export", image, path, "--no-progress")
	r, err := client.CopyFileFromContainer(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || len(got) != len(after) {
		t.Fatalf("read %d bytes of %s, want %d: %v", len(got), image, len(after), err)
	}
	var stale []int
	for start := 0; start < len(after); start += objectSize {
		end := start + objectSize
		switch {
		case bytes.Equal(got[start:end], after[start:end]):
		case bytes.Equal(got[start:end], before[start:end]):
			stale = append(stale, start/objectSize)
		default:
			t.Fatalf("object %d of %s holds neither payload", start/objectSize, image)
		}
	}
	return stale
}

// TestMultiClusterRBDMirrorSnapshotCopy follows one source checkpoint to the destination.
// In bridge mode the path to the receiver is slow enough to observe the copy
// unfinished; the receiver then restarts and must finish the same copy. Host
// mode has no path shaping and checks a completed copy across a restart, in a
// named namespace that maps to another one where the release can.
func TestMultiClusterRBDMirrorSnapshotCopy(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) { testRBDMirrorSnapshotCopy(t, mode.Host) })
	}
}

func testRBDMirrorSnapshotCopy(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t, opts...)
	const pool, name = "tc-rbd-copy", "volume"
	const size, objectSize = 32 << 20, 256 << 10
	var sourceNamespace, destinationNamespace string
	sourceImage, image := pool+"/"+name, pool+"/"+name
	if host {
		sourceNamespace, destinationNamespace = "blue", "green"
		if harness.RBDNamespaceMappingUnsupported(t, ctx, source) || harness.RBDNamespaceMappingUnsupported(t, ctx, destination) {
			destinationNamespace = sourceNamespace
		}
		sourceImage, image = pool+"/"+sourceNamespace+"/"+name, pool+"/"+destinationNamespace+"/"+name
	}
	for cluster, namespace := range map[*ceph.Container]string{source: sourceNamespace, destination: destinationNamespace} {
		if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rbd", PGNum: 1}); err != nil {
			t.Fatal(err)
		}
		if err := rbd.InitPool(ctx, cluster, pool); err != nil {
			t.Fatal(err)
		}
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
		if namespace != "" {
			if _, err := rbd.CreateNamespace(ctx, cluster, pool, namespace); err != nil {
				t.Fatal(err)
			}
		}
	}
	link, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux), rbdmirror.WithConfig(rbdmirror.Config{Source: source, Destination: destination, Pool: pool, SourceNamespace: sourceNamespace, DestinationNamespace: destinationNamespace}))
	if link != nil {
		cleanupRBDMirror(t, link, time.Minute)
	}
	if err != nil {
		t.Fatal(err)
	}
	before, after, last := harness.RBDMultiClusterPayload(size, 23), harness.RBDMultiClusterPayload(size, 97), harness.RBDMultiClusterPayload(size, 151)
	if err := sourceClient.CopyToContainer(ctx, before, "/tmp/rbd-copy-seed", 0o600); err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "import", "/tmp/rbd-copy-seed", sourceImage, "--object-size", "256K", "--image-feature", "layering,exclusive-lock", "--no-progress")
	harness.ExecCommand(t, ctx, sourceClient, "rm", "-f", "/tmp/rbd-copy-seed")
	// A removed snapshot moves the source's IDs ahead, so that a copy never has
	// its source snapshot's number.
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "snap", "create", sourceImage+"@offset", "--no-progress")
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "snap", "rm", sourceImage+"@offset", "--no-progress")
	if err := link.EnableImage(ctx, name); err != nil {
		t.Fatal(err)
	}
	harness.RBDMultiClusterWaitMirror(t, ctx, destinationClient, image, before)
	replaying := harness.RBDMirrorReplayReady(t, ctx, link, name, rbdmirror.ModeSnapshot, sourceNamespace, destinationNamespace)

	info, err := harness.RBDMirrorPoolInfo(ctx, sourceClient, pool, "")
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		UUID string `json:"mirror_uuid"`
	}
	if err := json.Unmarshal(info, &policy); err != nil || policy.UUID == "" {
		t.Fatalf("source mirror UUID in %s: %v", info, err)
	}

	// checkpoint writes the whole image and retains the snapshot that the
	// source assigned, confirmed by the source client's own listing.
	checkpoint := func(payload []byte) rbdmirror.SnapshotCheckpoint {
		t.Helper()
		harness.RBDMultiClusterWriteRange(t, ctx, sourceClient, sourceImage, size, 0, payload)
		var id uint64
		out := harness.RBDOutput(t, ctx, sourceClient, "mirror", "image", "snapshot", sourceImage)
		if _, err := fmt.Sscanf(string(out), "Snapshot ID: %d", &id); err != nil {
			t.Fatalf("snapshot command printed %q: %v", out, err)
		}
		selected, err := link.SnapshotCheckpoint(ctx, name, id)
		if err != nil {
			t.Fatal(err)
		}
		var listed bool
		for _, row := range rbdNativeSnapshots(t, ctx, sourceClient, sourceImage) {
			listed = listed || row.ID == id && row.Namespace.Type == "mirror" && row.Namespace.State == "primary"
		}
		if !listed || selected.SnapshotID != id || selected.SourceMirrorUUID != policy.UUID || selected.SourceImageID != replaying.SourceImageID || selected.DestinationImageID != replaying.DestinationImageID {
			t.Fatalf("checkpoint %+v, native ID %d listed=%t, mirror UUID %s", selected, id, listed, policy.UUID)
		}
		return selected
	}
	// native finds the copy in the destination client's own listing.
	native := func(selected rbdmirror.SnapshotCheckpoint) *rbdNativeSnapshot {
		t.Helper()
		var found *rbdNativeSnapshot
		for _, row := range rbdNativeSnapshots(t, ctx, destinationClient, image) {
			if row.Namespace.State == "non-primary" && row.Namespace.UUID == policy.UUID && row.Namespace.SourceID == selected.SnapshotID {
				if found != nil {
					t.Fatalf("two native copies of %d", selected.SnapshotID)
				}
				found = &row
			}
		}
		return found
	}
	evaluate := func(want rbdexpect.MirrorSnapshot) rbdexpect.MirrorSnapshotEvaluation {
		t.Helper()
		observed, err := link.SnapshotCopy(ctx, want.Checkpoint)
		if err != nil {
			t.Fatal(err)
		}
		result, err := want.Evaluate(observed)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	// waitComplete polls with the one retained checkpoint. A pinned copy may
	// only be unfinished meanwhile, never replaced or gone.
	waitComplete := func(want rbdexpect.MirrorSnapshot) rbdmirror.SnapshotCopy {
		t.Helper()
		done, err := harness.Observe(ctx, 5*time.Minute, 35*time.Second, time.Second, func(probe context.Context) (rbdexpect.MirrorSnapshotEvaluation, bool, error) {
			observed, err := link.SnapshotCopy(probe, want.Checkpoint)
			if err != nil {
				return rbdexpect.MirrorSnapshotEvaluation{}, false, err
			}
			result, err := want.Evaluate(observed)
			if err == nil && !result.Matched && want.LocalID != 0 && result.Mismatches[0].Reason != rbdexpect.MirrorSnapshotMismatchIncomplete {
				err = fmt.Errorf("the pinned copy did not survive: %v", result)
			}
			return result, result.Matched, err
		})
		if err != nil {
			t.Fatalf("%v: %v", done.Value, err)
		}
		observed := done.Value.Observed
		if observed.LocalID == want.Checkpoint.SnapshotID {
			t.Fatalf("the copy has its source snapshot's number %d, which this test must tell apart", observed.LocalID)
		}
		if row := native(want.Checkpoint); row == nil || row.ID != observed.LocalID || row.Namespace.Complete == nil || !*row.Namespace.Complete {
			t.Fatalf("native copy %+v, observed %+v", row, observed)
		}
		return observed
	}
	restart := func(whileStopped func()) {
		t.Helper()
		grace := 5 * time.Second
		if err := link.Stop(ctx, &grace); err != nil {
			t.Fatal(err)
		}
		whileStopped()
		if err := link.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}

	var first rbdmirror.SnapshotCheckpoint
	var copied rbdmirror.SnapshotCopy
	if host {
		first = checkpoint(after)
		copied = waitComplete(rbdexpect.MirrorSnapshot{Checkpoint: first, Complete: true})
		restart(func() {})
	} else {
		daemon := link.Daemons()[0]
		inspect, err := daemon.Inspect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		endpoint := inspect.NetworkSettings.Networks[harness.StaticFacts(source).NetworkName]
		if endpoint == nil || !endpoint.IPAddress.IsValid() {
			t.Fatalf("daemon %s has no endpoint on the source network", daemon.DaemonName)
		}
		lease, err := fault.ApplyNetworkProfile(ctx, source, clusteraccess.OSDs(t, source)[0].Container, fault.NetworkProfile{
			HelperImage: harness.NetemImage(t), Plane: ceph.PublicNetworkPlane, Peer: endpoint.IPAddress, Rate: rbdMirrorBandwidthRate})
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
		first = checkpoint(after)
		// A receiver that restarts before it copied an object deletes the
		// copy and starts another, so wait for native progress.
		var progress *rbdNativeSnapshot
		for deadline := time.Now().Add(2 * time.Minute); progress == nil || progress.Namespace.Copied == 0; time.Sleep(time.Second) {
			if time.Now().After(deadline) {
				t.Fatalf("no copy progress through the limited path: %+v", progress)
			}
			progress = native(first)
		}
		unfinished := evaluate(rbdexpect.MirrorSnapshot{Checkpoint: first})
		copied = unfinished.Observed
		if !unfinished.Matched || copied.LocalID != progress.ID {
			t.Fatalf("%v, native %+v", unfinished, progress)
		}
		if early := evaluate(rbdexpect.MirrorSnapshot{Checkpoint: first, Complete: true, LocalID: copied.LocalID}); early.Matched || early.Mismatches[0].Reason != rbdexpect.MirrorSnapshotMismatchIncomplete {
			t.Fatalf("an unfinished copy passes: %v", early)
		}
		if stale := rbdStaleObjects(t, ctx, destinationClient, image, objectSize, before, after); len(stale) == 0 {
			t.Fatal("the destination already holds the new bytes of an unfinished copy")
		}
		restart(func() {
			if err := lease.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			// The path is open again but nothing receives: the stored copy
			// stays unfinished.
			if stopped := evaluate(rbdexpect.MirrorSnapshot{Checkpoint: first, LocalID: copied.LocalID}); !stopped.Matched {
				t.Fatal(stopped)
			}
		})
		t.Logf("RBD_MIRROR_COPY source snapshot %d is destination snapshot %d, unfinished at object %d before the restart", first.SnapshotID, copied.LocalID, progress.Namespace.Copied)
	}
	waitComplete(rbdexpect.MirrorSnapshot{Checkpoint: first, Complete: true, LocalID: copied.LocalID})
	restarted := harness.RBDMirrorReplayReady(t, ctx, link, name, rbdmirror.ModeSnapshot, sourceNamespace, destinationNamespace)
	if restarted.InstanceID == replaying.InstanceID {
		t.Fatalf("the receiver kept instance %s across the restart", restarted.InstanceID)
	}
	// Completion does not prove the bytes; the destination's client does. A
	// receiver that resumes a copy starts one object late (Ceph Tracker 83225):
	// that object keeps the prior bytes although the copy is reported complete.
	stale := rbdStaleObjects(t, ctx, destinationClient, image, objectSize, before, after)
	if len(stale) > 1 || host && len(stale) != 0 {
		t.Fatalf("objects %v kept the prior bytes after the copy completed", stale)
	}

	// A newer completed checkpoint never answers for the first one, whose copy
	// rbd-mirror may remove by then.
	second := checkpoint(last)
	newer := waitComplete(rbdexpect.MirrorSnapshot{Checkpoint: second, Complete: true})
	harness.VerifyRBDBytes(t, ctx, destinationClient, image, last)
	if newer.LocalID == copied.LocalID {
		t.Fatalf("two checkpoints share copy %d", newer.LocalID)
	}
	older := evaluate(rbdexpect.MirrorSnapshot{Checkpoint: first, Complete: true, LocalID: copied.LocalID})
	if !older.Matched && older.Mismatches[0].Reason != rbdexpect.MirrorSnapshotMismatchMissing {
		t.Fatal(older)
	}
	if crossed, err := (rbdexpect.MirrorSnapshot{Checkpoint: first, Complete: true}).Evaluate(newer); err != nil || crossed.Matched || crossed.Mismatches[0].Reason != rbdexpect.MirrorSnapshotMismatchCheckpoint {
		t.Fatalf("the newer copy passes for the first checkpoint: %v, %v", crossed, err)
	}
	t.Logf("RBD_MIRROR_COPY source snapshots %d and %d completed as destination snapshots %d and %d; instance %s then %s; objects %v kept the prior bytes after the restart; the first copy now: %v",
		first.SnapshotID, second.SnapshotID, copied.LocalID, newer.LocalID, replaying.InstanceID, restarted.InstanceID, stale, older)
}
