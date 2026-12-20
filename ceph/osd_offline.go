package ceph

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"time"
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
	return d.openOfflineTool(ctx, image, "")
}

// OpenOfflineToolWithWorkspace opens an attachment like OpenOfflineTool and
// mounts the named cluster-local directory at /work. All attachments choosing
// the same nonblank name share read/write access until cluster termination.
// Coordinate writers and use distinct names for independent transfers.
//
//purpose:condition,native
func (d *DetachedOSD) OpenOfflineToolWithWorkspace(ctx context.Context, image, name string) (*OSDOfflineTool, error) {
	if strings.TrimSpace(name) == "" {
		return nil, invalidRequest("offline workspace name must not be blank")
	}
	return d.openOfflineTool(ctx, image, offlineWorkspaceName(name))
}

func (d *DetachedOSD) openOfflineTool(ctx context.Context, image, workspace string) (*OSDOfflineTool, error) {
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
	if err := checkOSDToolMount(ctx); err != nil {
		return nil, classify(ErrEnvironmentUnavailable, err)
	}
	if err := c.osdFleet().reopenPreflight(ctx, d); err != nil {
		return nil, err
	}
	volume := c.fleet.stores.volumeStorage()
	work, err := c.prepareOfflineWorkspace(ctx, workspace)
	if err != nil {
		return nil, err
	}
	t := &OSDOfflineTool{detached: d, tool: newOfflineStoreTool()}
	d.offlineTool = t
	t.tool.workspace = work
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
	if t.closed {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := t.tool.close(ctx); err != nil {
		return err
	}
	t.closed = true
	if t.detached.offlineTool == t {
		t.detached.offlineTool = nil
	}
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
		return fmt.Errorf("grow osd.%d block: exit %d: %s", d.id, r.ExitCode, r.Stderr)
	}
	expected := d.store
	expected.block = inode + ":" + target
	actual, err := c.fleet.stores.volumeStorage().retainedStore(ctx, d.id)
	if err != nil {
		return err
	}
	if actual != expected {
		return fmt.Errorf("unexpected osd.%d store identity after growth", d.id)
	}
	d.store = actual
	return nil
}

type offlineWorkspace struct{ volume, dir string }

// prepareOfflineWorkspace runs while the caller holds c.mu.
func (c *Container) prepareOfflineWorkspace(ctx context.Context, workspace string) (offlineWorkspace, error) {
	volume := c.fleet.stores.volumeStorage()
	if workspace == "" {
		return offlineWorkspace{}, nil
	}
	if volume == nil {
		return offlineWorkspace{}, invalidRequest("offline workspace needs a volume-backed OSD store")
	}
	if err := volume.check(ctx); err != nil {
		return offlineWorkspace{}, err
	}
	dir := osdVolumeHelperPath + "/" + workspace
	if _, err := command(ctx, volume.helper, "mkdir", "-p", "--", dir); err != nil {
		return offlineWorkspace{}, fmt.Errorf("prepare offline workspace: %w", err)
	}
	// mkdir -p follows an existing symlink, including one into a sibling store.
	for _, args := range [][]string{{"test", "-d", dir}, {"test", "!", "-L", dir}} {
		if _, err := command(ctx, volume.helper, args...); err != nil {
			return offlineWorkspace{}, fmt.Errorf("offline workspace is missing or a symbolic link: %w", err)
		}
	}
	return offlineWorkspace{volume: volume.name, dir: workspace}, nil
}

func offlineWorkspaceName(name string) string {
	return fmt.Sprintf("work-%x", sha256.Sum256([]byte(name)))
}
