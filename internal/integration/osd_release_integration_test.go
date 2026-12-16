//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_osd_volume_storage))))

//ci: timeout=30m job-timeout=40 image-roles=essential,client

package integration_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func TestOSDExternalPurgeRelease(t *testing.T) {
	for _, backing := range []string{"volume", "memory", "local", "memstore"} {
		if !t.Run(backing, func(t *testing.T) { osdExternalPurgeRelease(t, backing) }) {
			return
		}
	}
}

func osdExternalPurgeRelease(t *testing.T, backing string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	beforeVolumes, beforeHelpers := osdVolumeInventory(t, ctx, docker.Client)
	image, opts := harness.IntegrationImages(t)
	storage := ceph.OSDStorage{}.WithBlockSize(512 << 20).WithStartupBenchmark(ceph.OSDBenchmarkSkip)
	switch backing {
	case "volume":
		storage = storage.WithVolume()
	case "memory":
		storage = storage.WithInMemory(2 << 30)
	case "memstore":
		storage = storage.WithObjectStore(ceph.OSDMemStore)
	}
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)), ceph.WithOSDStorage(storage))
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	if err != nil {
		t.Fatal(err)
	}
	osds := clusteraccess.OSDs(t, cluster)
	original, sibling := osds[0], osds[1]
	id := strconv.Itoa(original.ID)
	oldUUID := osdMemoryIdentities(t, ctx, cluster)[original.ID]
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "release-data", Application: "rados", Replicas: 2, MinSize: 1, PGNum: 8})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, cluster, pool.Name, "seed")
	if err := original.Release(ctx); err == nil || !strings.Contains(err.Error(), "is still registered") {
		t.Fatalf("expected refusal containing %q, got %v", "is still registered", err)
	}
	// These commands play the SUT: Release must only acknowledge their result.
	harness.CephCommand(t, ctx, cluster, "osd", "crush", "reweight", "osd."+id, "0")
	harness.CephCommand(t, ctx, cluster, "osd", "out", id)
	if err := harness.ObserveCluster(cluster).WaitForPGClean(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stopOSDForExternalPurge(ctx, id, cluster.Ceph, original.Stop); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	for {
		states, err := harness.ObserveCluster(cluster).OSDStates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		down := false
		for _, state := range states {
			if state.ID == original.ID {
				down = !state.Up
			}
		}
		if down {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("OSD did not become down")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	if err := original.Release(ctx); err == nil || !strings.Contains(err.Error(), "is still registered") {
		t.Fatalf("expected refusal containing %q, got %v", "is still registered", err)
	}
	harness.CephCommand(t, ctx, cluster, "osd", "purge", id, "--yes-i-really-mean-it")
	if err := original.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := docker.Client.ContainerInspect(ctx, original.GetContainerID(), mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatal("released container remains", err)
	}
	if backing == "volume" || backing == "memory" {
		osdMemoryExec(t, ctx, sibling, "test", "!", "-e", "/var/lib/ceph/osd/ceph-"+id)
		osdMemoryExec(t, ctx, sibling, "test", "-d", "/var/lib/ceph/osd/ceph-"+strconv.Itoa(sibling.ID))
	}
	replacement, err := cluster.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	current := osdMemoryIdentities(t, ctx, cluster)
	if replacement.ID != original.ID || current[replacement.ID] == oldUUID {
		t.Fatalf("expected reused ID with fresh UUID: old=%d/%s new=%d/%s", original.ID, oldUUID, replacement.ID, current[replacement.ID])
	}
	if err := original.Release(ctx); err != nil {
		t.Fatal("completed Release is not idempotent", err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, cluster, pool.Name, "recovered")
	osdVolumeData(t, ctx, cluster, pool.Name, "seed")
	osdVolumeData(t, ctx, cluster, pool.Name, "replacement-write")
	if err := cluster.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	afterVolumes, afterHelpers := osdVolumeInventory(t, ctx, docker.Client)
	if !slices.Equal(beforeVolumes, afterVolumes) || !slices.Equal(beforeHelpers, afterHelpers) {
		t.Fatal("owned volume/helper remains after teardown")
	}
	t.Logf("external purge -> Release -> reuse verified: backend=%s id=%s old_uuid=%s new_uuid=%s", backing, id, oldUUID, current[replacement.ID])
}
