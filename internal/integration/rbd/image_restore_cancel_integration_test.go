package rbd_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

// TestRBDCanceledRestoreLeavesTheDestinationToTheCaller cancels a full and an
// incremental restore after their first bytes reached the destination. How much
// arrived depends on timing and is only logged. The test requires what the
// documentation promises for every amount: the image is not deleted or rolled
// back, and the documented recovery leads to the complete content.
func TestRBDCanceledRestoreLeavesTheDestinationToTheCaller(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	cluster, client := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	const (
		pool     = "tc-restore-cancel"
		original = pool + "/original"
		restored = pool + "/restored"
		size     = 32 << 20
	)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 8, Replicas: 1, MinSize: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, pool); err != nil {
		t.Fatal(err)
	}
	before, after := harness.RBDMultiClusterPayload(size, 19), harness.RBDMultiClusterPayload(size, 61)
	if err := client.CopyToContainer(ctx, before, "/tmp/rbd-restore-original", 0o600); err != nil {
		t.Fatal(err)
	}
	harness.RBDOutput(t, ctx, client, "import", "/tmp/rbd-restore-original", original,
		"--object-size", "1M", "--image-feature", "layering", "--no-progress")
	harness.RBDOutput(t, ctx, client, "snap", "create", original+"@baseline")
	var full, delta bytes.Buffer
	if err := rbd.ExportBackup(ctx, client, original, &full); err != nil {
		t.Fatal(err)
	}
	harness.RBDMultiClusterWriteRange(t, ctx, client, original, size, 0, after)
	harness.RBDOutput(t, ctx, client, "snap", "create", original+"@next")
	if err := rbd.ExportIncremental(ctx, client, original+"@next", "baseline", &delta); err != nil {
		t.Fatal(err)
	}

	// The write limit of librbd stretches each import to several seconds.
	slow := func() {
		harness.RBDOutput(t, ctx, client, "config", "pool", "set", pool, "rbd_qos_write_bps_limit", "2097152")
	}
	fast := func() {
		harness.RBDOutput(t, ctx, client, "config", "pool", "remove", pool, "rbd_qos_write_bps_limit")
	}

	slow()
	cancelRestoreAfterFirstWrite(t, ctx, client, []string{"rbd", "diff", restored, "--format", "json"},
		func(ctx context.Context) error {
			return rbd.RestoreBackup(ctx, client, restored, bytes.NewReader(full.Bytes()))
		})
	fast()
	if slices.Contains(rbdImageNames(t, ctx, client, pool), "restored") {
		written := rbdWrittenBytes(t, harness.RBDOutput(t, ctx, client, "diff", restored, "--format", "json"))
		t.Logf("the canceled full restore left an image with %d of %d bytes and snapshots %v", written, size, rbdSnapshotNames(t, ctx, client, restored))
		err := rbd.RestoreBackup(ctx, client, restored, bytes.NewReader(full.Bytes()))
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("a restore over the remaining image returned %v", err)
		}
		if !slices.Contains(rbdImageNames(t, ctx, client, pool), "restored") {
			t.Fatal("the refused restore removed the existing image")
		}
		removeRBDImageAfterWatch(t, ctx, client, restored)
	} else {
		t.Log("the canceled full restore left no image")
	}
	if err := rbd.RestoreBackup(ctx, client, restored, bytes.NewReader(full.Bytes())); err != nil {
		t.Fatal(err)
	}
	harness.VerifyRBDBytes(t, ctx, client, restored, before)

	slow()
	cancelRestoreAfterFirstWrite(t, ctx, client, []string{"rbd", "diff", restored, "--from-snap", "baseline", "--format", "json"},
		func(ctx context.Context) error {
			return rbd.RestoreIncremental(ctx, client, restored, bytes.NewReader(delta.Bytes()))
		})
	fast()
	harness.VerifyRBDBytes(t, ctx, client, restored+"@baseline", before)
	written := rbdWrittenBytes(t, harness.RBDOutput(t, ctx, client, "diff", restored, "--from-snap", "baseline", "--format", "json"))
	snapshots := rbdSnapshotNames(t, ctx, client, restored)
	t.Logf("the canceled incremental restore left %d of %d bytes written and snapshots %v", written, size, snapshots)
	if slices.Contains(snapshots, "next") {
		harness.VerifyRBDBytes(t, ctx, client, restored, after)
		harness.RBDOutput(t, ctx, client, "snap", "rm", restored+"@next", "--no-progress")
	}
	harness.RBDOutput(t, ctx, client, "snap", "rollback", restored+"@baseline", "--no-progress")
	harness.VerifyRBDBytes(t, ctx, client, restored, before)
	if err := rbd.RestoreIncremental(ctx, client, restored, bytes.NewReader(delta.Bytes())); err != nil {
		t.Fatal(err)
	}
	harness.VerifyRBDBytes(t, ctx, client, restored, after)
	harness.VerifyRBDBytes(t, ctx, client, restored+"@next", after)
}

// cancelRestoreAfterFirstWrite runs restore, cancels it when the diff command
// shows written data, and requires that the cancellation ended it. A restore
// that ends before the cancellation reaches it fails the test, because it says
// nothing about an interrupted one.
func cancelRestoreAfterFirstWrite(t *testing.T, ctx context.Context, client testcontainers.Container, diff []string, restore func(context.Context) error) {
	t.Helper()
	running, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- restore(running) }()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	probe := errors.New("no probe ran")
	for written := int64(0); written == 0; {
		select {
		case err := <-done:
			t.Fatalf("the restore ended before it was canceled: %v; the last look at the destination: %v", err, probe)
		case <-tick.C:
		}
		// The destination of a full restore does not exist at first.
		out, err := multicluster.Exec(ctx, client, diff...)
		if err != nil {
			probe = err
			continue
		}
		probe = errors.New("no data was written yet")
		written = rbdWrittenBytes(t, out)
	}
	cancel()
	err := <-done
	if err == nil {
		t.Fatal("the restore finished although it was canceled after its first write")
	}
	if !errors.Is(err, context.Canceled) || errors.Is(err, ceph.ErrNativeFailure) || errors.Is(err, ceph.ErrEnvironmentUnavailable) {
		t.Fatalf("the canceled restore returned %v", err)
	}
}

func rbdWrittenBytes(t *testing.T, data []byte) int64 {
	t.Helper()
	var extents []struct {
		Length int64 `json:"length"`
	}
	if err := json.Unmarshal(data, &extents); err != nil {
		t.Fatalf("decode rbd diff: %v", err)
	}
	var total int64
	for _, extent := range extents {
		total += extent.Length
	}
	return total
}

func rbdImageNames(t *testing.T, ctx context.Context, client testcontainers.Container, pool string) []string {
	t.Helper()
	var names []string
	if err := json.Unmarshal(harness.RBDOutput(t, ctx, client, "ls", pool, "--format", "json"), &names); err != nil {
		t.Fatal(err)
	}
	return names
}

func rbdSnapshotNames(t *testing.T, ctx context.Context, client testcontainers.Container, image string) []string {
	t.Helper()
	var snapshots []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(harness.RBDOutput(t, ctx, client, "snap", "ls", image, "--format", "json"), &snapshots); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(snapshots))
	for _, snapshot := range snapshots {
		names = append(names, snapshot.Name)
	}
	return names
}

// removeRBDImageAfterWatch removes image and its snapshots. The watch of the
// stopped import refuses the removal until the OSD expires it.
func removeRBDImageAfterWatch(t *testing.T, ctx context.Context, client testcontainers.Container, image string) {
	t.Helper()
	harness.RBDOutput(t, ctx, client, "snap", "purge", image, "--no-progress")
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err := multicluster.Exec(ctx, client, "rbd", "rm", image, "--no-progress")
		if err == nil {
			return
		}
		var failure *ceph.NativeFailure
		if !errors.As(err, &failure) || failure.Errno != "EBUSY" && failure.ExitCode != 16 || time.Now().After(deadline) {
			t.Fatalf("remove %s: %v", image, err)
		}
		t.Logf("the image is still in use: %v", err)
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Second):
		}
	}
}
