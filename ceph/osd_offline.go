package ceph

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// OSDOfflineTool owns one isolated attachment to a DetachedOSD's volume-backed
// store. Close ends access before Reopen. The cluster retains the store and
// closes outstanding tools during Terminate. A tool image needs sleep, python3
// and the native programs the caller selects; it gets no admin credentials
// or network and cannot see sibling OSD directories. The OSD's own keyring
// remains in its store. Updated project essential/all images provide
// ceph-objectstore-tool and ceph-kvstore-tool. A compatible official or custom
// toolkit is also supported; its tools must match the retained store version.
// The selected store is
// mounted at /store, on the Docker engine rather than the caller's filesystem.
type OSDOfflineTool struct {
	detached *DetachedOSD
	tool     *offlineStoreTool
	closed   bool
}

// StorePath is this attachment's engine-local path to the retained OSD store,
// for example the --data-path argument of ceph-objectstore-tool. The path is
// usable only inside the tool container while this attachment remains open.
//
//purpose:handoff
func (t *OSDOfflineTool) StorePath() string { return "/store" }

// OpenOfflineTool attaches a tool container from image to this detached store.
// It refuses consumed or stale handles and another attachment. The returned
// handle also owns partial startup: when it is non-nil, Close must succeed
// before Reopen, another tool or checkpoint work can start. Ordinary named
// volume BlueStore is the supported backend, as for Detach; container-local,
// tmpfs, MemStore and device-backed stores are not implied.
//
// Supply a caller-selected tool image, such as a project essential/all image
// with offline tools, compatible with the retained store version. Missing tools
// fail explicitly; no alternate image is selected.
//
// Native tools may change PG or object data. Reopen still validates whoami,
// OSD/cluster UUIDs, keyring and the block file's inode/size; replacing those
// identity files or the block file is refused rather than repaired. Recovery
// of corrupted bytes and any daemon restart remain explicit test steps.
//
//purpose:condition,native
func (d *DetachedOSD) OpenOfflineTool(ctx context.Context, image string) (*OSDOfflineTool, error) {
	return d.openOfflineTool(ctx, image, "", nil)
}

// OpenOfflineToolWithWorkspace opens an attachment like OpenOfflineTool and
// mounts the named cluster-local directory at /work. All attachments choosing
// the same nonblank name share read/write access until explicit release or cluster termination.
// Coordinate writers and use distinct names for independent transfers.
//
//purpose:condition,native
func (d *DetachedOSD) OpenOfflineToolWithWorkspace(ctx context.Context, image, name string) (*OSDOfflineTool, error) {
	if strings.TrimSpace(name) == "" {
		return nil, invalidRequest("offline workspace name must not be blank")
	}
	return d.openOfflineTool(ctx, image, offlineWorkspaceName(name), nil)
}

// OpenOSDOfflineTool opens a prepared OSD in the named shared workspace
// during this complete MON outage. Use it to collect maps with update-mon-db.
// It verifies local identity without contacting MONs. Close any returned
// tool before group recovery. Reopen still requires live validation.
//
//purpose:condition,native
func (g *DetachedMonitors) OpenOSDOfflineTool(ctx context.Context, d *DetachedOSD, image, name string) (*OSDOfflineTool, error) {
	if g == nil || len(g.members) == 0 || d == nil || d.cluster != g.members[0].cluster || strings.TrimSpace(name) == "" {
		return nil, invalidRequest("need a prepared outage, OSD and workspace")
	}
	return d.openOfflineTool(ctx, image, offlineWorkspaceName(name), g)
}

func (d *DetachedOSD) openOfflineTool(ctx context.Context, image, workspace string, g *DetachedMonitors) (*OSDOfflineTool, error) {
	if d == nil || d.cluster == nil {
		return nil, invalidRequest("offline access needs a detached OSD")
	}
	if strings.TrimSpace(image) == "" {
		return nil, invalidRequest("offline tool image must not be blank")
	}
	c := d.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := c.osdFleet().checkOfflineHandle(d); err != nil {
		return nil, err
	}
	if err := d.checkCheckpointTool(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	volume := c.fleet.stores.volumeStorage()
	if g != nil {
		if err := g.checkGroup(c, false); err != nil {
			return nil, err
		}
		expected, ok := g.prepared[d]
		if !ok || expected != d.store || d.checkpoint != nil {
			return nil, invalidRequest("OSD not prepared for this outage")
		}
		actual, err := volume.retainedStore(ctx, d.id)
		if err != nil {
			return nil, err
		}
		if actual != expected {
			return nil, invalidRequest("prepared OSD store changed: %s", expected.changedFiles(actual))
		}
	}
	if err := checkOSDToolMount(ctx); err != nil {
		return nil, classifyDocker(ctx, err)
	}
	if g == nil {
		if err := c.osdFleet().reopenPreflight(ctx, d); err != nil {
			return nil, err
		}
	}
	work, err := c.prepareOfflineWorkspace(ctx, workspace)
	if err != nil {
		return nil, err
	}
	t := &OSDOfflineTool{detached: d, tool: newOfflineStoreTool()}
	d.offlineTool = t
	t.tool.workspace = work
	t.tool.rocksDB = c.settings.offlineRocksDB(d.id, c.staticFacts().CephVersion)
	err = t.tool.start(ctx, c, image, volume.name, fmt.Sprintf("ceph-%d", d.id), "/store")
	return t, err
}

// Run executes one native command in the isolated tool. Pass /store as the
// native tool's data path. NativeCommand's timeout, output and input limits
// apply, including binary stdout for PG export. A nonzero exit code is a
// result, not an error. Cancellation or a lost reply may leave the command's
// mutation applied; nothing retries or undoes it. If its end is unconfirmed,
// subsequent commands are refused until Close removes the tool container.
// Calls serialize with Close, Reopen and checkpoint mutations.
//
//purpose:condition,native
func (t *OSDOfflineTool) Run(ctx context.Context, command NativeCommand) (NativeCommandResult, error) {
	if t == nil || t.detached == nil || t.detached.cluster == nil {
		return NativeCommandResult{}, invalidRequest("offline tool is unavailable")
	}
	c := t.detached.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return NativeCommandResult{}, err
	}
	defer c.mu.Unlock()
	if t.closed || t.detached.offlineTool != t {
		return NativeCommandResult{}, invalidRequest("offline tool is closed or stale")
	}
	return t.tool.run(ctx, command)
}

// Close removes this tool attachment and its processes before releasing the
// store for Reopen or another offline operation. It preserves the retained
// store, retries incomplete removal, and is idempotent after success. ctx
// bounds this attempt; an error retains ownership for retry or Terminate.
//
// Close the original handle. A copy cannot remove an attachment.
//
//purpose:condition,native,lifetime
func (t *OSDOfflineTool) Close(ctx context.Context) error {
	if t == nil || t.detached == nil || t.detached.cluster == nil {
		return invalidRequest("offline tool is unavailable")
	}
	c := t.detached.cluster
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	return t.closeLocked(ctx)
}

func (t *OSDOfflineTool) closeLocked(ctx context.Context) error {
	return t.closeWith(ctx, t.tool.close)
}

// closeWith keeps the reservation until removal succeeds under the topology lock.
func (t *OSDOfflineTool) closeWith(ctx context.Context, remove func(context.Context) error) error {
	if t.closed {
		return nil
	}
	if t.detached.offlineTool != t {
		return invalidRequest("offline tool is stale")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := remove(ctx); err != nil {
		return err
	}
	t.closed = true
	t.detached.offlineTool = nil
	return nil
}

// GrowBlock extends the detached OSD's sparse block file in place to
// newSize bytes. Close any checkpoint first. This does not expand BlueFS or
// start the daemon. If execution or verification fails after the write, the
// old identity remains authoritative and Reopen may reject the store.
//
//purpose:condition
func (t *OSDOfflineTool) GrowBlock(ctx context.Context, newSize int64) error {
	if t == nil || t.detached == nil || t.detached.cluster == nil {
		return invalidRequest("offline tool is unavailable")
	}
	d := t.detached
	c := d.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if t.closed || d.offlineTool != t || d.checkpoint != nil {
		return invalidRequest("growth requires an active offline tool and no checkpoint")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	// A command of this tool may have changed the store since the last read.
	if err := c.osdFleet().reopenPreflight(ctx, d); err != nil {
		return err
	}
	inode, size, _ := strings.Cut(d.store.block, ":")
	old, err := strconv.ParseInt(size, 10, 64)
	if err != nil || newSize <= old {
		return invalidRequest("block target must exceed retained size %s", size)
	}
	target := strconv.FormatInt(newSize, 10)
	const grow = `import os, stat, sys
fd = os.open("/store/block", os.O_WRONLY | os.O_NOFOLLOW)
s = os.fstat(fd)
if not stat.S_ISREG(s.st_mode) or (s.st_ino, s.st_size) != tuple(map(int, sys.argv[1:3])):
    sys.exit("block identity changed")
os.ftruncate(fd, int(sys.argv[3]))
os.close(fd)`
	r, err := t.tool.run(ctx, NativeCommand{Argv: []string{"python3", "-c", grow, inode, size, target}, Timeout: time.Minute, MaxStdout: 1024, MaxStderr: 1024})
	if err != nil {
		return err
	}
	if r.ExitCode != 0 {
		if strings.TrimSpace(string(r.Stderr)) == "block identity changed" {
			return invalidRequest("grow osd.%d block: block identity changed", d.id)
		}
		return fmt.Errorf("grow osd.%d block: %w", d.id, nativeFailure("python3", r.ExitCode, nil, r.Stderr))
	}
	// The command above changed the block file. Read the store again, so that
	// only a store with the requested size becomes the retained identity.
	expected := d.store
	expected.block = inode + ":" + target
	actual, err := c.fleet.stores.volumeStorage().retainedStore(ctx, d.id)
	if err != nil {
		return err
	}
	if actual != expected {
		return fmt.Errorf("unexpected osd.%d store identity after growth: %s", d.id, expected.changedFiles(actual))
	}
	d.store = actual
	return nil
}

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

// ReleaseWorkspace removes this tool's shared files once every attachment
// to this generation has closed. Retry errors with a fresh context. Once
// removal starts, the name remains unavailable until success. Later calls
// through this handle never affect a new generation.
//
//purpose:lifetime
func (t *OSDOfflineTool) ReleaseWorkspace(ctx context.Context) error {
	if t == nil {
		return invalidRequest("missing offline tool")
	}
	return t.tool.releaseWorkspace(ctx)
}

func (t *offlineStoreTool) releaseWorkspace(ctx context.Context) error {
	if t == nil || t.cluster == nil || t.workspace.generation == nil {
		return invalidRequest("missing offline workspace")
	}
	c := t.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	w := t.workspace.generation
	if w.storage.workspaces[w.name] != w {
		return nil
	}
	if len(w.users) != 0 {
		return invalidRequest("close every workspace attachment first")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := w.storage.check(ctx); err != nil {
		return err
	}
	w.releasing = true
	if _, err := command(ctx, w.storage.helper, "python3", "-c", workspaceScript, osdVolumeHelperPath, w.dir, w.identity, "release"); err != nil {
		return fmt.Errorf("release offline workspace: %w", err)
	}
	delete(w.storage.workspaces, w.name)
	return nil
}

func offlineWorkspaceName(name string) string {
	return fmt.Sprintf("work-%x", sha256.Sum256([]byte(name)))
}
