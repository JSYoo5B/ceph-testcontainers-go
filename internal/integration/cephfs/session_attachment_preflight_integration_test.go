package cephfs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestCephFSUnusedAttachmentAfterPreflight(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, _ := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, append(opts, ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1<<30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)))...)
	fs := cephfs.Filesystems(cluster)[0]
	group := createGroupIfSupported(t, ctx, cluster, fs, subvolume.GroupConfig{Name: "existing"})
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "existing"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := volume.CreateSnapshot(ctx, "source")
	if err != nil {
		t.Fatal(err)
	}
	for index, mode := range []string{"group duplicate", "subvolume duplicate", "clone duplicate", "removed source"} {
		if mode == "group duplicate" && group == nil {
			t.Log("group duplicate not checked: the release refuses every group creation")
			continue
		}
		t.Run(mode, func(t *testing.T) {
			pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: fmt.Sprintf("preflight-%d", index), Application: "cephfs"})
			if err != nil {
				t.Fatal(err)
			}
			attachment, err := fs.AddDataPool(ctx, pool.Name)
			if err != nil {
				t.Fatal(err)
			}
			var reason string
			switch mode {
			case "group duplicate":
				reason = `subvolume group "existing" already exists`
				_, err = subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: "existing", DataPool: pool.Name})
			case "subvolume duplicate":
				reason = `subvolume "existing" in group "" already exists`
				_, err = subvolume.Create(ctx, fs, subvolume.Config{Name: "existing", DataPool: pool.Name})
			case "clone duplicate":
				reason = `clone target subvolume "existing" already exists`
				_, err = snapshot.Clone(ctx, subvolume.CloneConfig{Name: "existing", DataPool: pool.Name})
			case "removed source":
				reason = "subvolume snapshot has been removed"
				if err := snapshot.Remove(ctx); err != nil {
					t.Fatal(err)
				}
				_, err = snapshot.Clone(ctx, subvolume.CloneConfig{Name: "copy", DataPool: pool.Name})
			}
			requireInvalidRequest(t, err, reason)
			if err := attachment.RemoveUnused(ctx); err != nil {
				t.Fatalf("preflight made attachment sticky: %v", err)
			}
			if err := pool.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
	if group == nil {
		t.Run("unreadable native group", func(t *testing.T) { testUnreadableGroupKeepsDataPool(t, ctx, cluster, fs) })
	}
}

// testUnreadableGroupKeepsDataPool selects an attached pool in the layout of a
// native group named like a directory of the volumes module. A release that
// cannot read a group must keep the pool attached until the group is gone.
func testUnreadableGroupKeepsDataPool(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem) {
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "group-layout", Application: "cephfs"})
	if err != nil {
		t.Fatal(err)
	}
	attachment, err := fs.AddDataPool(ctx, pool.Name)
	if err != nil {
		t.Fatal(err)
	}
	dataPools := func() []int64 {
		t.Helper()
		var native struct {
			MDSMap struct {
				DataPools []int64 `json:"data_pools"`
			} `json:"mdsmap"`
		}
		data := harness.MustCeph(t, ctx, cluster, "fs", "get", fs.FilesystemName, "--format", "json")
		if err := json.Unmarshal(data, &native); err != nil {
			t.Fatal(err)
		}
		return native.MDSMap.DataPools
	}
	before := dataPools()
	harness.MustCeph(t, ctx, cluster, "fs", "subvolumegroup", "create", fs.FilesystemName, "_legacy", "--pool_layout", pool.Name)
	err = attachment.RemoveUnused(ctx)
	_ = harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityCephFSGroupInfo, "fs subvolumegroup info")
	if after := dataPools(); len(before) != 2 || !slices.Equal(after, before) {
		t.Fatalf("data pools after the refused removal = %v, want the two pools %v", after, before)
	}
	harness.MustCeph(t, ctx, cluster, "fs", "subvolumegroup", "rm", fs.FilesystemName, "_legacy")
	if err := attachment.RemoveUnused(ctx); err != nil {
		t.Fatal(err)
	}
	if after := dataPools(); len(after) != 1 {
		t.Fatalf("data pools after the removal = %v, want one", after)
	}
	if err := pool.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}
