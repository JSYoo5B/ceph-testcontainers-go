//go:build all || (integration && features)

package cephfs_test

import (
	"context"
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
	if source.Resize(ctx, 12345) == nil {
		t.Fatal("retained source resized")
	}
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

const ownedQuotaIO = cephFSQuotaObservation + `import cephfs, errno, os, sys, time
name, root, other, phase, limit = sys.argv[1:]
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=name.encode())
def read(directory):
    fd = fs.open(directory + "/baseline", os.O_RDONLY)
    try:
        return fs.read(fd, 0, 64)
    finally:
        fs.close(fd)
def create(path):
    fd = fs.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        fs.write(fd, b"frozen", 0)
        fs.fsync(fd, 0)
    finally:
        fs.close(fd)
def quota(key):
    try:
        return int(fs.getxattr(root, "ceph.quota." + key))
    except cephfs.Error as e:
        if e.errno != errno.ENODATA:
            raise
        return None
try:
    if phase == "seed":
        create(root + "/baseline")
        assert quota("max_files") is None
    elif phase == "prepare":
        if limit != "0":
            fs.setxattr(root, "ceph.quota.max_bytes", b"8388608", 0)
            fs.setxattr(root, "ceph.quota.max_files", limit.encode(), 0)
    elif phase == "clone":
        assert read(root) == read(other) == b"frozen"
        fs.unlink(root + "/baseline")
        assert read(other) == b"frozen"
    else:
        def sample():
            return dict(limit=quota("max_files") or 0, files=int(fs.getxattr(root, "ceph.dir.rfiles")),
                        directories=int(fs.getxattr(root, "ceph.dir.rsubdirs")),
                        entries=int(fs.getxattr(root, "ceph.dir.rentries")))
        print(observe_quota(sample, int(limit), entries=2, timeout=45))
        assert read(root) == b"frozen"
        if phase == "deny":
            try:
                create(root + "/extra")
            except cephfs.Error as e:
                assert e.errno == errno.EDQUOT, e
            else:
                raise AssertionError("file creation escaped quota")
            create(other + "/control")
            fs.unlink(other + "/control")
        else:
            assert (quota("max_bytes") or 0) == (8388608 if limit == "5" else 0)
            create(root + "/extra")
            fs.unlink(root + "/extra")
    print(phase, quota("max_files"), quota("max_bytes"))
finally:
    fs.shutdown()
`
