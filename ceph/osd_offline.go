package ceph

import (
	"context"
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
// bounds this attempt, including the wait for other topology operations. The
// removal that follows the wait also has a limit of one minute. An error
// retains ownership for retry or Terminate.
//
// Close the original handle. A copy cannot remove an attachment.
//
//purpose:condition,native,lifetime
func (t *OSDOfflineTool) Close(ctx context.Context) error {
	if t == nil || t.detached == nil || t.detached.cluster == nil {
		return invalidRequest("offline tool is unavailable")
	}
	c := t.detached.cluster
	// Not lockTopologyStep: Close also works on a terminated cluster.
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
	ctx, cancel := context.WithTimeout(ctx, offlineToolCloseTimeout)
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
