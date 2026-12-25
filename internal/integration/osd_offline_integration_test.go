//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_osd_volume_storage))))

//ci: timeout=30m job-timeout=40 image-roles=essential,client

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// TestOSDOfflineTools verifies native PG/object mutations on one detached
// store, its sibling's continued availability, and reopen with actual data.
func TestOSDOfflineTools(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	toolIDs := func() []string {
		t.Helper()
		list, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: make(mobycl.Filters).Add("label", "org.testcontainers.ceph.offline-tool")})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, c := range list.Items {
			ids = append(ids, c.ID)
		}
		slices.Sort(ids)
		return ids
	}
	before := toolIDs()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume()))
	c, err := ceph.Run(ctx, image, opts...)
	if c != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 3*time.Minute)
			defer done()
			if err := c.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	osd, err := c.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddOSD(ctx); err != nil {
		t.Fatal(err)
	}
	pool, err := c.CreatePool(ctx, ceph.PoolConfig{Name: "offline-tools", Application: "rados", Replicas: 2, MinSize: 1, PGNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, c, pool.Name, "seed")
	flag, err := override.SetOSDFlag(ctx, c, ceph.OSDFlagNoOut, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = flag.Restore(context.WithoutCancel(ctx)) }()

	if !t.Run("pinned-preflight", func(t *testing.T) {
		t.Setenv("DOCKER_API_VERSION", "1.44")
		report, err := preflight.Observe(ctx, preflight.Request{Capabilities: []preflight.Capability{preflight.CapabilityVolumeSubpath}})
		if err != nil || report.Engine.ClientAPI != "1.44" || report.Verdict(preflight.CapabilityVolumeSubpath) != preflight.StateUnavailable || len(report.Helpers) != 0 {
			t.Fatalf("expected subpath refusal before detach: %s %v", report, err)
		}
	}) {
		return
	}
	toolImage := harness.OfflineToolImage(t, c)
	harness.RequireOfflineSubpath(t, ctx,
		preflight.ImageRequest{Image: toolImage, Contract: preflight.ImageContractObjectstoreTool},
		preflight.ImageRequest{Image: toolImage, Contract: preflight.ImageContractBluestoreTool},
	)
	d, err := osd.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !t.Run("pinned-client", func(t *testing.T) {
		t.Setenv("DOCKER_API_VERSION", "1.43")
		tool, err := d.OpenOfflineTool(ctx, harness.OfflineToolImage(t, c))
		if tool != nil || !errors.Is(err, ceph.ErrEnvironmentUnavailable) ||
			!strings.Contains(err.Error(), "1.43") || !strings.Contains(err.Error(), "1.45") ||
			!strings.Contains(err.Error(), "DOCKER_API_VERSION") {
			t.Fatalf("expected API refusal before tool setup, got %v, %v", tool, err)
		}
		if !slices.Equal(before, toolIDs()) {
			t.Fatal("API refusal changed offline attachments")
		}
	}) {
		return
	}
	missingCtx, missingDone := context.WithTimeout(ctx, 3*time.Second)
	// Reserved test hosts are excluded from CI image discovery: this image
	// must fail here, not during the batch's successful-image preparation.
	failed, missingErr := d.OpenOfflineTool(missingCtx, "ceph-offline-missing.invalid/ceph-offline-missing:never")
	missingDone()
	if missingErr == nil || failed == nil {
		t.Fatal("missing image did not retain failed setup ownership", missingErr)
	}
	if _, err := d.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("reopen during failed setup: %v", err)
	}
	if err := failed.Close(ctx); err != nil {
		t.Fatal("close failed image setup", err)
	}
	tool, err := d.OpenOfflineTool(ctx, toolImage)
	if err != nil {
		t.Fatal(err)
	}
	stale := *tool
	if err := stale.Close(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("copied tool close: %v", err)
	}
	run := func(args ...string) ceph.NativeCommandResult {
		t.Helper()
		r, err := tool.Run(ctx, ceph.NativeCommand{Argv: args, Timeout: 2 * time.Minute, MaxStdout: 4 << 20, MaxStderr: 1 << 20})
		if err != nil || r.ExitCode != 0 {
			t.Fatalf("offline %s: exit=%d err=%v stderr=%s", args[0], r.ExitCode, err, r.Stderr)
		}
		return r
	}
	if _, err := d.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("reopen with tool: %v", err)
	}
	if _, err := tool.Run(ctx, ceph.NativeCommand{Argv: []string{"tc-program-that-does-not-exist"}, Timeout: time.Second, MaxStdout: 1024, MaxStderr: 1024}); !errors.Is(err, ceph.ErrImageCapability) {
		t.Fatalf("missing tool: %v", err)
	}
	// Only the selected subdirectory is attached; the sibling remains live.
	run("python3", "-c", `import os; assert sorted(os.listdir('/store')).count('whoami')==1; assert not os.path.exists('/store/../ceph-1'); assert not os.path.exists('/tc/osd-volume')`)
	osdVolumeData(t, ctx, c, pool.Name, "sibling")
	base := []string{"ceph-objectstore-tool", "--data-path", tool.StorePath(), "--no-mon-config"}
	pgs := run(append(slices.Clone(base), "--op", "list-pgs")...)
	listed := run(append(slices.Clone(base), "--op", "list")...).Stdout
	var pgid, object string
	for _, line := range strings.Split(string(listed), "\n") {
		var row []json.RawMessage
		if json.Unmarshal([]byte(line), &row) != nil || len(row) != 2 {
			continue
		}
		var obj struct {
			OID string `json:"oid"`
		}
		if json.Unmarshal(row[1], &obj) == nil && obj.OID == "known-payload" {
			if err := json.Unmarshal(row[0], &pgid); err != nil {
				t.Fatal(err)
			}
			object = string(row[1])
			break
		}
	}
	if pgid == "" || object == "" {
		t.Fatalf("native list did not locate seeded object: %s", listed)
	}
	if !pgs.Complete() || !slices.Contains(strings.Fields(string(pgs.Stdout)), pgid) {
		t.Fatalf("list-pgs missing seeded PG %s: %s", pgid, pgs.Stdout)
	}
	readArgs := append(slices.Clone(base), "--pgid", pgid, object, "get-bytes", "-")
	payload := run(readArgs...).Stdout
	if len(payload) != 1048583 {
		t.Fatalf("offline payload length=%d", len(payload))
	}
	run(append(slices.Clone(base), "--pgid", pgid, "--op", "export", "--file", "/tmp/retained-pg")...)
	run(append(slices.Clone(base), "--pgid", pgid, object, "remove")...)
	missing, err := tool.Run(ctx, ceph.NativeCommand{Argv: readArgs, Timeout: time.Minute, MaxStdout: 4 << 20, MaxStderr: 1 << 20})
	if err != nil || missing.ExitCode == 0 {
		t.Fatalf("native object deletion not observed: exit=%d err=%v", missing.ExitCode, err)
	}
	run(append(slices.Clone(base), "--pgid", pgid, "--op", "remove", "--force")...)
	run(append(slices.Clone(base), "--op", "import", "--file", "/tmp/retained-pg")...)
	if restored := run(readArgs...).Stdout; !bytes.Equal(restored, payload) {
		t.Fatal("PG import did not restore the exported payload")
	}
	run("ceph-bluestore-tool", "fsck", "--path", tool.StorePath())
	if err := tool.Close(ctx); err != nil {
		t.Fatal(err)
	}
	nextTool, err := d.OpenOfflineTool(ctx, toolImage)
	if err != nil {
		t.Fatal(err)
	}
	if err := stale.Close(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("stale close: %v", err)
	}
	if err := tool.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("new reservation lost: %v", err)
	}
	if err := nextTool.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := d.Reopen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.OpenOfflineTool(ctx, toolImage); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("consumed offline handle: %v", err)
	}
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, c, pool.Name, "reopened")
	// Teardown owns a final unclosed attachment, including a canceled command.
	d, err = reopened.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tool, err = d.OpenOfflineTool(ctx, toolImage)
	if err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err = tool.Run(short, ceph.NativeCommand{Argv: []string{"sleep", "30"}, Timeout: time.Minute, MaxStdout: 1024, MaxStderr: 1024})
	stop()
	if err == nil {
		t.Fatal("canceled command passed")
	}
	if err := c.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if after := toolIDs(); !slices.Equal(before, after) {
		t.Fatalf("offline tool attachments leaked: before=%v after=%v", before, after)
	}
	t.Logf("OSD_OFFLINE_NATIVE pg_export_import=true object_delete=true fsck=true payload_bytes=%d sibling=true reopen=true canceled_cleanup=true", len(payload))
}
