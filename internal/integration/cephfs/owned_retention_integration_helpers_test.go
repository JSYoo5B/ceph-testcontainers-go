package cephfs_test

import (
	"context"
	_ "embed"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/testcontainers/testcontainers-go"
)

func exerciseOwnedFileQuota(t *testing.T, ctx context.Context, fs *cephfs.Filesystem, client testcontainers.Container, other *subvolume.Subvolume) {
	t.Helper()
	source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "file-quota"})
	if err != nil {
		t.Fatal(err)
	}
	check := func(phase string, limit string) {
		t.Helper()
		t.Log(string(cephFSSubvolumeExec(t, ctx, client, "python3", "-c", ownedQuotaIO, source.FilesystemName, source.Path, other.Path, phase, limit)))
	}
	check("seed", "0")
	for _, prior := range []string{"0", "5"} {
		check("prepare", prior)
		change, err := source.OverrideFileQuota(ctx, 2)
		if change != nil {
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := change.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		check("deny", "2")
		if err := change.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		check("restore", prior)
	}
	if err := source.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}

// Exercise the owned transition separately so the raw recipe still proves
// that external retention cannot grant clone authority.
func exerciseOwnedRetention(t *testing.T, ctx context.Context, fs *cephfs.Filesystem, client testcontainers.Container, groupName string) {
	t.Helper()
	source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "owned", GroupName: groupName})
	if err != nil {
		t.Fatal(err)
	}
	cephFSSubvolumeExec(t, ctx, client, "python3", "-c", ownedQuotaIO, source.FilesystemName, source.Path, "", "seed", "0")
	snap, err := source.CreateSnapshot(ctx, "saved")
	if err != nil {
		t.Fatal(err)
	}
	if err := source.RemoveRetainingSnapshots(ctx); err != nil {
		t.Fatal(err)
	}
	requireInvalidRequest(t, source.Resize(ctx, 12345), "subvolume has been removed")
	if _, err := subvolume.SnapshotInfo(ctx, fs, source.Name, source.GroupName, snap.Name); err != nil {
		t.Fatal(err)
	}
	clone, err := snap.Clone(ctx, subvolume.CloneConfig{Name: "owned-copy", GroupName: source.GroupName})
	if err != nil {
		t.Fatal(err)
	}
	restored, err := clone.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cephFSSubvolumeExec(t, ctx, client, "python3", "-c", ownedQuotaIO, source.FilesystemName, restored.Path, snap.Path, "clone", "0")
	if err := snap.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restored.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}

var ownedQuotaIO = cephFSQuotaObservation + ownedQuotaIOBody

//go:embed scripts/owned_quota_io.py
var ownedQuotaIOBody string
