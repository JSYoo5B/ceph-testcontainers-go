//go:build all || (integration && features)

package cephfs_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

func testCephFSGroupSupportAndPendingClone(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t,
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1<<30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(cephfs.Config{Name: "groups"}))
	fs := cephfs.Filesystems(cluster)[0]
	supported := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityCephFSGroupInfo)
	group, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: "owned"})
	if supported {
		if err != nil {
			t.Fatal(err)
		}
		if err := group.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		_ = harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityCephFSGroupInfo, "fs subvolumegroup info")
		if group != nil {
			t.Fatal("the refused creation returned a handle")
		}
	}
	if names, err := subvolume.GroupNames(ctx, fs); err != nil || len(names) != 0 {
		t.Fatalf("groups = %v, %v, want none", names, err)
	}
	// A group that another client created is unreadable too.
	if _, err := cluster.Ceph(ctx, "fs", "subvolumegroup", "create", fs.FilesystemName, "external"); err != nil {
		t.Fatal(err)
	}
	_, infoErr := subvolume.GroupInfo(ctx, fs, "external")
	inherited, createErr := subvolume.Create(ctx, fs, subvolume.Config{Name: "inherited", GroupName: "external"})
	if supported {
		if err := errors.Join(infoErr, createErr); err != nil {
			t.Fatal(err)
		}
		if err := inherited.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		_ = harness.RequireCapabilityRefused(t, infoErr, cluster, harness.CapabilityCephFSGroupInfo, "fs subvolumegroup info")
		_ = harness.RequireCapabilityRefused(t, createErr, cluster, harness.CapabilityCephFSGroupInfo, "fs subvolumegroup info")
		if names, err := subvolume.Names(ctx, fs, "external"); inherited != nil || err != nil || len(names) != 0 {
			t.Fatalf("the refused creation left subvolumes %v, %v", names, err)
		}
	}

	source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "source"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := source.CreateSnapshot(ctx, "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	// The native delay keeps the clone pending.
	delay, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: "mgr/volumes/snapshot_clone_delay", Value: "20"})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if err := delay.Restore(cleanup); err != nil {
			t.Error("restore the clone delay", err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "canceled"})
	if err != nil {
		t.Fatal(err)
	}
	info, err := subvolume.SnapshotInfo(ctx, fs, source.Name, "", snapshot.Name)
	listed := err == nil && slices.Contains(info.PendingClones, subvolume.SnapshotPendingClone{Name: clone.Name})
	if err != nil || !info.HasPendingClones || listed != supported || (!supported && len(info.PendingClones) != 0) {
		t.Fatalf("snapshot of a pending clone: %+v, %v", info, err)
	}
	if err := snapshot.Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("removal of a snapshot with a pending clone: %v", err)
	}
	if err := clone.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	if info, err := subvolume.SnapshotInfo(ctx, fs, source.Name, "", snapshot.Name); err != nil || info.HasPendingClones {
		t.Fatalf("snapshot after the cancellation: %+v, %v", info, err)
	}
	if err := clone.RemovePartial(ctx); err != nil {
		t.Fatal(err)
	}
	if err := delay.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	second, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "completed"})
	if err != nil {
		t.Fatal(err)
	}
	completed, err := second.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(snapshot.Remove(ctx), completed.Remove(ctx), source.Remove(ctx)); err != nil {
		t.Fatal(err)
	}
	t.Logf("CEPHFS_GROUP_SUPPORT group metadata %t, pending clones listed %t", supported, listed)
}
