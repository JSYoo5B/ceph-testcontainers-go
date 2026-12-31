package snapschedule

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

// localCephFS stands in for the libcephfs binding with the calls that the
// listing script makes, on a local directory tree. Like Client::path_walk, the
// local filesystem follows a symlink in the middle of a path, and statx with
// AT_SYMLINK_NOFOLLOW does not follow one at its end.
const localCephFS = `import os
CEPH_STATX_INO, CEPH_STATX_MODE, AT_SYMLINK_NOFOLLOW = 1, 2, 4
class Entry:
    def __init__(self, name): self.d_name = os.fsencode(name)
class LibCephFS:
    def __init__(self, **kwargs): pass
    def conf_set(self, name, value): pass
    def mount(self, filesystem_name): pass
    def shutdown(self): pass
    def statx(self, path, mask, flags):
        s = os.stat(path, follow_symlinks=flags != AT_SYMLINK_NOFOLLOW)
        return {'ino': s.st_ino, 'mode': s.st_mode}
    def opendir(self, path): return iter([Entry(name) for name in os.listdir(os.fsdecode(path))])
    def readdir(self, handle): return next(handle, None)
    def closedir(self, handle): pass
`

func TestSnapshotListingScriptBindsTheInodeToTheListedDirectory(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}
	root := t.TempDir()
	module := filepath.Join(root, "module")
	mkdir := func(path string) {
		t.Helper()
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mkdir(module)
	if err := os.WriteFile(filepath.Join(module, "cephfs.py"), []byte(localCephFS), 0o600); err != nil {
		t.Fatal(err)
	}
	list := func(directory string) (uint64, []string, error) {
		cmd := exec.CommandContext(t.Context(), python, "-c", snapshotInodeListScript, "tc", directory)
		cmd.Env = append(os.Environ(), "PYTHONPATH="+module, "PYTHONDONTWRITEBYTECODE=1")
		out, err := cmd.Output()
		if err != nil {
			return 0, nil, err
		}
		return parseSnapshotListing(out)
	}
	parent, current := filepath.Join(root, "parent"), filepath.Join(root, "current")
	backup := filepath.Join(parent, "backup")
	mkdir(filepath.Join(backup, ".snap", "first"))
	original, names, err := list(backup)
	if err != nil || original == 0 || !slices.Equal(names, []string{"first"}) {
		t.Fatalf("directory: inode %d, names %v, %v", original, names, err)
	}
	// A symlink in the middle of the path leads to the directory that is
	// listed, so its inode is reported.
	if err := os.Symlink(parent, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if inode, _, err := list(filepath.Join(root, "link", "backup")); err != nil || inode != original {
		t.Fatalf("through a parent symlink: inode %d, want %d, %v", inode, original, err)
	}
	// A symlink in place of the directory has an inode of its own, which would
	// stay the same while its target is replaced.
	mkdir(filepath.Join(current, ".snap", "other"))
	if err := os.Rename(backup, filepath.Join(parent, "moved")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(current, backup); err != nil {
		t.Fatal(err)
	}
	if inode, names, err := list(backup); err == nil {
		t.Fatalf("a symlink was listed as inode %d with %v", inode, names)
	}
}
