//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_osd_volume_storage))))

//ci: timeout=30m job-timeout=40 image-roles=essential,client

package integration_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// A sole replica provides the recovered bytes: no peer can backfill data after
// the store's BlueStore label is overwritten and its checkpoint restored.
func TestOSDCheckpointRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	beforeVolumes, beforeHelpers := osdVolumeInventory(t, ctx, docker.Client)
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithBlockSize(512<<20)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	if err != nil {
		t.Fatal(err)
	}
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "checkpoint-data", Application: "rados", Replicas: 1, MinSize: 1, PGNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, cluster, pool.Name, "seed")
	osd := clusteraccess.OSDs(t, cluster)[0]
	d, err := osd.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Refusing a budget happens before a copy becomes usable. Its returned
	// ownership still needs an explicit Close before the next checkpoint.
	tooSmall, err := d.Checkpoint(ctx, 1)
	if err == nil || tooSmall == nil {
		t.Fatal("undersized checkpoint budget was not refused", err)
	}
	if err := tooSmall.Close(ctx); err != nil {
		t.Fatal(err)
	}
	p, err := d.Checkpoint(ctx, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reopen(ctx); err == nil || !strings.Contains(err.Error(), "close the OSD checkpoint before Reopen") {
		t.Fatalf("expected refusal containing %q, got %v", "close the OSD checkpoint before Reopen", err)
	}
	tool, err := d.OpenOfflineTool(ctx, harness.EssentialImage(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Restore(ctx); err == nil || !strings.Contains(err.Error(), "close the offline tool before checkpoint operations") {
		t.Fatalf("expected refusal containing %q, got %v", "close the offline tool before checkpoint operations", err)
	}
	command := ceph.NativeCommand{Argv: []string{"python3", "-c", `import hashlib
p='/store/block'
with open(p,'r+b',buffering=0) as f:
 before=f.read(4096); f.seek(0); f.write(bytes(4096)); f.seek(0); after=f.read(4096)
assert before!=after, 'mutation did not change BlueStore label bytes'
print(hashlib.sha256(before).hexdigest())`}, Timeout: time.Minute, MaxStdout: 1024, MaxStderr: 4096, Label: "checkpoint store mutation"}
	mutation, err := tool.Run(ctx, command)
	if err != nil || mutation.ExitCode != 0 {
		t.Fatalf("mutate checkpointed store: %v exit=%d stderr=%s", err, mutation.ExitCode, mutation.Stderr)
	}
	before := strings.TrimSpace(string(mutation.Stdout))
	if err := tool.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	tool, err = d.OpenOfflineTool(ctx, harness.EssentialImage(t))
	if err != nil {
		t.Fatal(err)
	}
	command.Argv = []string{"python3", "-c", `import hashlib
with open('/store/block','rb') as f: print(hashlib.sha256(f.read(4096)).hexdigest())`}
	command.Label = "restored store readback"
	after, err := tool.Run(ctx, command)
	if err != nil || after.ExitCode != 0 || strings.TrimSpace(string(after.Stdout)) != before {
		t.Fatalf("restored label hash differs: %v exit=%d", err, after.ExitCode)
	}
	if err := tool.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// The checkpoint remains reusable until Close, which leaves restored data.
	if err := p.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal("idempotent checkpoint Close", err)
	}
	reopened, err := d.Reopen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reopened == nil || reopened.GetContainerID() == osd.GetContainerID() {
		t.Fatal("checkpoint store was not reopened in a successor container")
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, cluster, pool.Name, "restored")
	if err := p.Restore(ctx); err == nil || !strings.Contains(err.Error(), "checkpoint is closed, incomplete or stale") {
		t.Fatalf("expected refusal containing %q, got %v", "checkpoint is closed, incomplete or stale", err)
	}
	if _, err := d.Checkpoint(ctx, 1<<30); err == nil || !strings.Contains(err.Error(), "detached OSD generation is stale") {
		t.Fatalf("expected refusal containing %q, got %v", "detached OSD generation is stale", err)
	}
	// Leaving another checkpoint open exercises fixture-owned teardown rather
	// than relying only on the explicit Close path above.
	next, err := reopened.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remaining, err := next.Checkpoint(ctx, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := remaining.Close(ctx); err != nil {
		t.Fatal("checkpoint Close after fixture teardown", err)
	}
	afterVolumes, afterHelpers := osdVolumeInventory(t, ctx, docker.Client)
	if !slices.Equal(beforeVolumes, afterVolumes) || !slices.Equal(beforeHelpers, afterHelpers) {
		t.Fatal("checkpoint teardown retained volume/helper resources")
	}
	t.Log("OSD_CHECKPOINT restored=true repeated_restore=true sole_replica_payload=true budget=1073741824")
}
