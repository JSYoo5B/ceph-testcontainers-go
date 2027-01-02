package ceph

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

type offlineWorkspace struct {
	volume, dir string
	generation  *workspaceGeneration
}

// The logical name is stable. A delayed helper can only remove the unique
// child it was given, even after a retry and reuse of the same name.
type workspaceGeneration struct {
	storage             *osdVolumeStorage
	name, dir, identity string
	users               map[*offlineStoreTool]bool
	releasing           bool
}

// prepareOfflineWorkspace runs while the caller holds c.mu.
func (c *Container) prepareOfflineWorkspace(ctx context.Context, workspace string) (offlineWorkspace, error) {
	if workspace == "" {
		return offlineWorkspace{}, nil
	}
	volume := c.fleet.stores.volumeStorage()
	if volume == nil {
		return offlineWorkspace{}, invalidRequest("offline workspace needs a volume-backed OSD store")
	}
	if err := volume.check(ctx); err != nil {
		return offlineWorkspace{}, err
	}
	if volume.workspaces == nil {
		volume.workspaces = make(map[string]*workspaceGeneration)
	}
	w := volume.workspaces[workspace]
	if w == nil {
		w = &workspaceGeneration{storage: volume, name: workspace, dir: workspace + "/" + uuid.NewString(), users: make(map[*offlineStoreTool]bool)}
	} else if w.releasing {
		return offlineWorkspace{}, invalidRequest("retry workspace release before reuse")
	}
	data, err := command(ctx, volume.helper, "python3", "-c", workspaceScript, osdVolumeHelperPath, w.dir, w.identity, "open")
	if err != nil {
		return offlineWorkspace{}, fmt.Errorf("offline workspace is missing, changed or a symbolic link: %w", err)
	}
	identity := strings.TrimSpace(string(data))
	if identity == "" {
		return offlineWorkspace{}, fmt.Errorf("missing offline workspace identity")
	}
	w.identity = identity
	volume.workspaces[workspace] = w
	return offlineWorkspace{volume: volume.name, dir: w.dir, generation: w}, nil
}

// Open the parent without following links. Python's fd-based rmtree does
// not follow links in exported data. Serialize retries across lost replies.
const workspaceScript = `import os, sys, fcntl, shutil, stat
root, path, expected, action = sys.argv[1:]
parent, child = path.split("/")
os.chdir(root)
if not expected:
    try: os.mkdir(parent, 0o700)
    except FileExistsError: pass
fd = os.open(parent, os.O_DIRECTORY | os.O_NOFOLLOW)
fcntl.flock(fd, fcntl.LOCK_EX)
os.fchdir(fd)
if not expected: os.mkdir(child, 0o700)
try: s = os.lstat(child)
except FileNotFoundError:
    if action == "release": sys.exit(0)
    raise
identity = "%d:%d" % (s.st_dev, s.st_ino)
if not stat.S_ISDIR(s.st_mode) or (expected and identity != expected):
    sys.exit("workspace identity changed")
if action == "release":
    if not shutil.rmtree.avoids_symlink_attacks: sys.exit("unsafe rmtree")
    shutil.rmtree(child)
else: print(identity)`

func offlineWorkspaceName(name string) string {
	return fmt.Sprintf("work-%x", sha256.Sum256([]byte(name)))
}
