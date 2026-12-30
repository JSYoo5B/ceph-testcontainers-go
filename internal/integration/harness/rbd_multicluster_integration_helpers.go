package harness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	rbdexpect "github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
)

// Receiver readiness and native bytes/checkpoints are separate assertions.
func RBDMirrorReplayReady(t *testing.T, ctx context.Context, link *rbdmirror.Container, name string, mode rbdmirror.Mode, sourceNamespace, destinationNamespace string) rbdmirror.ImageStatus {
	t.Helper()
	want := rbdmirror.ImageStatus{Name: name, Mode: mode, SourceNamespace: sourceNamespace, DestinationNamespace: destinationNamespace}
	status, err := link.WaitReplayReady(ctx, name)
	if err != nil {
		logRBDMirrorImageState(t, ctx, link, status.Pool, sourceNamespace, destinationNamespace, name)
		t.Fatalf("wait for RBD image %q mode=%s source=%q destination=%q want replaying=true: %v status=%+v", name, mode, sourceNamespace, destinationNamespace, err, status)
	}
	result, err := rbdexpect.MirrorImage{Select: want, Replaying: true}.Evaluate(status)
	if err != nil || !result.Matched {
		logRBDMirrorImageState(t, ctx, link, status.Pool, sourceNamespace, destinationNamespace, name)
		if err != nil {
			t.Fatalf("evaluate RBD image %q want replaying=true: %v status=%+v", name, err, status)
		}
		t.Fatalf("public RBD replay readiness differs: %v status=%+v", result, status)
	}
	t.Logf("public RBD replay-ready mode=%s source=%q destination=%q image=%s daemon=%s instance=%s", status.Mode, sourceNamespace, destinationNamespace, name, status.DaemonName, status.InstanceID)
	return status
}

func RBDMultiClusterPool(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, pool string) {
	t.Helper()
	CephCommand(t, ctx, cluster, "osd", "pool", "create", pool, "8")
	CephCommand(t, ctx, cluster, "osd", "pool", "set", pool, "pg_autoscale_mode", "off")
	ExecCommand(t, ctx, client, "rbd", "pool", "init", pool)
	if err := ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
}

func RBDMultiClusterPayload(size, seed int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*37+seed)%251 + 1)
	}
	return data
}

// This is a write fixture, not the backup encoder. Actual backup files above
// come from rbd export/export-diff. The public diff-v1 format permits small,
// deterministic ranged writes without host cgo or a mapped block device.
func RBDMultiClusterWriteRange(t *testing.T, ctx context.Context, client testcontainers.Container, image string, size, offset uint64, data []byte) {
	t.Helper()
	if offset > size || uint64(len(data)) > size-offset {
		t.Fatal("RBD fixture write exceeds image bounds")
	}
	diff := []byte("rbd diff v1\n")
	diff = append(diff, 's')
	diff = binary.LittleEndian.AppendUint64(diff, size)
	diff = append(diff, 'w')
	diff = binary.LittleEndian.AppendUint64(diff, offset)
	diff = binary.LittleEndian.AppendUint64(diff, uint64(len(data)))
	diff = append(diff, data...)
	diff = append(diff, 'e')
	if err := client.CopyToContainer(ctx, diff, "/tmp/rbd-fixture-write.diff", 0o600); err != nil {
		t.Fatal(err)
	}
	ExecCommand(t, ctx, client, "rbd", "import-diff", "/tmp/rbd-fixture-write.diff", image, "--no-progress")
}

func RBDMultiClusterWaitMirror(t *testing.T, parent context.Context, client testcontainers.Container, image string, expected []byte) {
	t.Helper()
	waitReplica(t, parent, client, replicaSpec{image: image, logStatus: true}, expected)
}

type replicaSpec struct {
	image                       string
	logStatus                   bool
	fsid, pool, namespace, name string
}

func waitReplica(t *testing.T, parent context.Context, client testcontainers.Container, spec replicaSpec, expected []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 4*time.Minute)
	defer cancel()
	const path = "/tmp/rbd-replica-expected"
	bound := 20 * time.Second
	if spec.pool != "" {
		bound = 35 * time.Second
		if err := client.CopyToContainer(ctx, expected, path, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for {
		attempt, stop := context.WithTimeout(ctx, bound)
		var err error
		if spec.pool != "" {
			code, out, runErr := RBDMultiClusterExec(attempt, client, "python3", "-c", RBDJournalIOScript, "read", spec.fsid, spec.pool, spec.namespace, spec.name, "0", path)
			if code != 0 || runErr != nil {
				err = fmt.Errorf("read exit=%d error=%v output=%s", code, runErr, out)
			} else {
				t.Logf("native replica evidence: %s", out)
			}
		} else {
			err = compareReplicaExport(attempt, client, spec.image, expected)
		}
		if err == nil && spec.logStatus {
			t.Logf("destination status=%s", RBDOutput(t, attempt, client, "mirror", "image", "status", spec.image, "--format", "json"))
		}
		stop()
		if err == nil {
			t.Logf("verified %s: %d bytes sha256=%x", spec.image, len(expected), sha256.Sum256(expected))
			return
		}
		select {
		case <-ctx.Done():
			statusCtx, statusCancel := context.WithTimeout(parent, 10*time.Second)
			_, status, _ := RBDMultiClusterExec(statusCtx, client, "rbd", "mirror", "image", "status", spec.image, "--format", "json")
			statusCancel()
			t.Fatalf("wait for %s mirror: %v; %v; status=%s", spec.image, ctx.Err(), err, status)
		case <-time.After(2 * time.Second):
		}
	}
}

func compareReplicaExport(ctx context.Context, client testcontainers.Container, image string, expected []byte) error {
	const path = "/tmp/rbd-mirror-result"
	if _, err := checkedExec(ctx, client, true, "rm", "-f", path); err != nil {
		return err
	}
	if _, err := checkedExec(ctx, client, true, "rbd", "export", image, path, "--no-progress"); err != nil {
		return err
	}
	reader, err := client.CopyFileFromContainer(ctx, path)
	if err != nil {
		return err
	}
	defer func() { _ = reader.Close() }()
	actual, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	if !bytes.Equal(actual, expected) {
		return fmt.Errorf("received %d bytes sha256=%x", len(actual), sha256.Sum256(actual))
	}
	return nil
}

func RBDMultiClusterExec(ctx context.Context, ctr testcontainers.Container, args ...string) (int, []byte, error) {
	return execContainer(ctx, ctr, 4*time.Minute, true, args...)
}

// logRBDMirrorImageState records both sites' native view of an image that
// did not become replay-ready.
func logRBDMirrorImageState(t *testing.T, ctx context.Context, link *rbdmirror.Container, pool, sourceNamespace, destinationNamespace, name string) {
	t.Helper()
	for _, site := range []struct {
		name, spec string
		run        func(context.Context, ...string) ([]byte, error)
	}{
		{"source", RBDScopeImage(pool, sourceNamespace, name), link.SourceRBD},
		{"destination", RBDScopeImage(pool, destinationNamespace, name), link.DestinationRBD},
	} {
		for _, args := range [][]string{{"info", site.spec, "--format", "json"}, {"mirror", "image", "status", site.spec, "--format", "json"}} {
			inspect, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			out, err := site.run(inspect, args...)
			stop()
			t.Logf("RBD %s %v: %s error=%v", site.name, args, out, err)
		}
	}
}

func RBDMultiClusterAssertPrimary(t *testing.T, ctx context.Context, client testcontainers.Container, image string, expected bool) {
	t.Helper()
	var info map[string]json.RawMessage
	if err := json.Unmarshal(RBDOutput(t, ctx, client, "info", image, "--format", "json"), &info); err != nil {
		t.Fatal(err)
	}
	var mirroring map[string]any
	if err := json.Unmarshal(info["mirroring"], &mirroring); err != nil {
		t.Fatal(err)
	}
	globalID, _ := mirroring["global_id"].(string)
	if mirroring["mode"] != "snapshot" || mirroring["state"] != "enabled" || globalID == "" || mirroring["primary"] != expected {
		t.Fatalf("%s has unexpected mirroring info: %+v; want snapshot mirroring primary=%v", image, mirroring, expected)
	}
}

func RBDMultiClusterPromote(t *testing.T, parent context.Context, client testcontainers.Container, image string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var last string
	for {
		attempt, stop := context.WithTimeout(ctx, 15*time.Second)
		code, out, err := RBDMultiClusterExec(attempt, client, "rbd", "mirror", "image", "promote", image)
		stop()
		if err == nil && code == 0 {
			return
		}
		last = fmt.Sprintf("exit=%d error=%v output=%s", code, err, out)
		select {
		case <-ctx.Done():
			t.Fatalf("wait for propagated demotion and promote %s: %v; %s", image, ctx.Err(), last)
		case <-ticker.C:
		}
	}
}
