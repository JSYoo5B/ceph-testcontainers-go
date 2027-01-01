package ceph

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
)

// OSDCheckpoint owns a private sparse copy of one detached volume-backed OSD
// store. It belongs to that detached generation and cannot be transferred.
// Restore may be repeated until Close, which must finish before Reopen.
// The cluster removes outstanding checkpoints during Terminate.
type OSDCheckpoint struct {
	detached                          *DetachedOSD
	path                              string
	maxBytes                          int64
	marker                            string
	ready, restoring, closing, closed bool
}

// Checkpoint copies the offline store under an explicit positive logical-byte
// budget, including 4096 bytes per entry. Sparse files remain sparse; the
// budget bounds one copy, and restoration needs a second copy plus the original
// store. The helper needs Python 3 and GNU cp. Each invocation is bounded by
// the cluster startup timeout. Only one checkpoint may be open for a detached
// generation. Close a returned checkpoint even when creation fails.
// This saves one OSD's bytes, not MON maps, peers or whole-cluster state.
//
//purpose:construction,condition
func (d *DetachedOSD) Checkpoint(ctx context.Context, maxBytes int64) (*OSDCheckpoint, error) {
	if d == nil || d.cluster == nil {
		return nil, invalidRequest("detached OSD is required")
	}
	if maxBytes <= 0 {
		return nil, invalidRequest("checkpoint byte budget must be positive")
	}
	c := d.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := d.checkpointTarget(ctx, false); err != nil {
		return nil, err
	}
	if d.checkpoint != nil {
		return nil, invalidRequest("a checkpoint already owns this detached OSD")
	}
	if err := c.osdFleet().reopenPreflight(ctx, d); err != nil {
		return nil, err
	}
	p := &OSDCheckpoint{detached: d, path: osdVolumeHelperPath + "/.checkpoint-" + uuid.NewString(), maxBytes: maxBytes}
	d.checkpoint = p
	if err := p.runCheckpointCommand(ctx, "create"); err != nil {
		return p, err
	}
	p.ready = true
	return p, nil
}

// Restore replaces this generation's offline store with the checkpoint's
// bytes and records the new block inode/size only after its saved identity and
// the down MON registration agree. It preserves the checkpoint for another
// restore.
//
// It first makes a second copy of the checkpoint beside the store. When it
// fails before the store was replaced, for example because that copy lacks
// space, and its command is confirmed to have ended, the store is unchanged: Close, offline tools and, after Close,
// Reopen work as before the call. A restore that failed later or whose end is
// unconfirmed may have left the store incomplete. It blocks tools, Close and
// Reopen until a retry completes; Terminate can instead discard the owned
// resources. A retry that fails does not lift this block.
//
// Restore never changes MON maps or peer state and does not reset a whole
// cluster.
//
//purpose:condition,lifetime
func (p *OSDCheckpoint) Restore(ctx context.Context) error {
	if p == nil || p.detached == nil || p.detached.cluster == nil {
		return invalidRequest("OSD checkpoint is required")
	}
	c := p.detached.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if p.closed || p.closing || !p.ready || p.detached.checkpoint != p {
		return invalidRequest("checkpoint is closed, incomplete or stale")
	}
	if err := p.detached.checkpointTarget(ctx, p.restoring); err != nil {
		return err
	}
	if err := p.settleCheckpointCommand(ctx); err != nil {
		return err
	}
	// Publish before dispatch: even a lost exec response may have renamed a
	// store, so cancellation cannot make the detached handle reopenable.
	interrupted := p.restoring
	p.restoring = true
	if err := p.runCheckpointCommand(ctx, "restore"); err != nil {
		var exit *NativeFailure
		if errors.As(err, &exit) && exit.ExitCode == checkpointStoreUnchanged {
			p.restoring = interrupted
		}
		return err
	}
	store, err := c.fleet.stores.retainedStore(ctx, p.detached.id)
	if err != nil {
		return err
	}
	if !checkpointSameIdentity(p.detached.store, store) {
		return invalidRequest("restored OSD identity differs from the detached generation")
	}
	candidate := *p.detached
	candidate.store = store
	if err := c.osdFleet().reopenPreflight(ctx, &candidate); err != nil {
		return err
	}
	p.detached.store = store
	p.restoring = false
	return nil
}

// Close discards only this checkpoint's private copy and staging directories.
// It preserves the detached OSD's current bytes. It is retryable and
// idempotent. An interrupted Restore must first complete by retrying Restore;
// Close cannot make a partially restored store safe to reopen.
//
//purpose:lifetime
func (p *OSDCheckpoint) Close(ctx context.Context) error {
	if p == nil || p.detached == nil || p.detached.cluster == nil {
		return invalidRequest("OSD checkpoint is required")
	}
	c := p.detached.cluster
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if p.closed {
		return nil
	}
	if p.detached.checkpoint != p {
		return invalidRequest("checkpoint is stale")
	}
	if p.restoring {
		return invalidRequest("checkpoint restoration is incomplete; retry Restore or terminate the cluster")
	}
	p.closing = true
	return p.cleanupLocked(ctx)
}

func (d *DetachedOSD) checkCheckpointReopen() error {
	if d.checkpoint != nil {
		return invalidRequest("close the OSD checkpoint before Reopen")
	}
	return nil
}

func (d *DetachedOSD) checkCheckpointTool() error {
	if p := d.checkpoint; p != nil && (!p.ready || p.restoring || p.closing || p.marker != "") {
		return invalidRequest("checkpoint creation or restoration is incomplete")
	}
	return nil
}

func checkpointSameIdentity(a, b osdStoreIdentity) bool {
	return a.whoami == b.whoami && a.osdUUID == b.osdUUID && a.clusterFSID == b.clusterFSID && a.keyring == b.keyring
}

// checkpointTarget checks the retained generation and the native registration.
// A retry of an interrupted restore cannot demand a complete on-disk store:
// its checkpoint still supplies that generation's original identity.
// The caller holds Container.mu.
func (d *DetachedOSD) checkpointTarget(ctx context.Context, restoring bool) error {
	c := d.cluster
	if d.reopened || c.fleet.osdHandles.detachedOf(d.id) != d || c.fleet.osdHandles.get(d.id) != nil {
		return invalidRequest("detached OSD generation is stale")
	}
	if d.offlineTool != nil {
		return invalidRequest("close the offline tool before checkpoint operations")
	}
	if !c.fleet.stores.hasVolume() {
		return invalidRequest("OSD volume storage is unavailable")
	}
	if err := c.fleet.stores.volumeStorage().check(ctx); err != nil {
		return err
	}
	if restoring {
		// Registration checks still precede retry mutation, independently of
		// the on-disk store that an interrupted swap may have left incomplete.
		return d.checkpointRegistration(ctx)
	}
	store, err := c.fleet.stores.retainedStore(ctx, d.id)
	if err != nil {
		return err
	}
	if !checkpointSameIdentity(store, d.store) {
		return invalid(errors.New("retained OSD identity changed since detach"))
	}
	candidate := *d
	candidate.store = store
	return c.osdFleet().reopenPreflight(ctx, &candidate)
}

func (d *DetachedOSD) checkpointRegistration(ctx context.Context) error {
	f := d.cluster.osdFleet()
	fsid, err := (osdMap{f.conn}).fsid(ctx)
	if err != nil {
		return err
	}
	if fsid != d.fsid {
		return invalid(errors.New("checkpoint cluster FSID changed"))
	}
	dump, err := (osdMap{f.conn}).removalDump(ctx)
	if err != nil {
		return err
	}
	state, ok := dump.osds[d.id]
	if !ok || state.Up || state.UUID != d.osdUUID {
		return invalid(errors.New("checkpoint OSD registration is absent, up or replaced"))
	}
	key, err := f.conn.ceph(ctx, "auth", "get-key", fmt.Sprintf("osd.%d", d.id))
	if err != nil {
		return err
	}
	stored, err := osdKeyringSecret(d.store.keyring, d.id)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(key)) != stored {
		return invalid(errors.New("checkpoint OSD MON key changed"))
	}
	return nil
}

// settleCheckpointCommand confirms the previous copy stopped. The caller holds Container.mu.
func (p *OSDCheckpoint) settleCheckpointCommand(ctx context.Context) error {
	if p.marker == "" {
		return nil
	}
	helper := p.detached.cluster.fleet.stores.volumeStorage().helper
	if err := supervised.Cancel(ctx, helper, "OSD checkpoint", p.marker); err != nil {
		return fmt.Errorf("checkpoint command may still run: %w", err)
	}
	p.marker = ""
	return nil
}

// runCheckpointCommand runs a bounded copy protocol. The caller holds Container.mu.
func (p *OSDCheckpoint) runCheckpointCommand(ctx context.Context, operation string) error {
	if err := p.settleCheckpointCommand(ctx); err != nil {
		return err
	}
	c := p.detached.cluster
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	helper := c.fleet.stores.volumeStorage().helper
	result, err := supervised.Command(ctx, helper, "OSD checkpoint", c.settings.startupTimeout, 4096, 4096,
		"python3", "-c", osdCheckpointScript, operation, osdVolumeDirectories.path(p.detached.id), p.path, strconv.FormatInt(p.maxBytes, 10))
	if err != nil {
		if marker, uncertain := supervised.Unconfirmed(err); uncertain {
			p.marker = marker
		}
		return err
	}
	if result.ExitCode != 0 {
		return nativeFailure("OSD checkpoint", result.ExitCode, result.Stdout, result.Stderr)
	}
	return nil
}

// cleanupLocked is also the teardown route for an interrupted restoration.
// It never writes the live-store path; teardown will discard that volume.
// The caller holds Container.mu.
func (p *OSDCheckpoint) cleanupLocked(ctx context.Context) error {
	if p.closed {
		return nil
	}
	if p.detached.cluster.closed {
		volume := p.detached.cluster.fleet.stores.volumeStorage()
		if volume == nil {
			p.closed, p.marker, p.detached.checkpoint = true, "", nil
			return nil
		}
		if volume.helper != nil {
			if _, err := volume.helper.State(ctx); errdefs.IsNotFound(err) {
				// A removed helper has no surviving command or process. Normal
				// owned-volume deletion now disposes of the checkpoint bytes.
				p.closed, p.marker, p.detached.checkpoint = true, "", nil
				return nil
			}
		}
	}
	if err := p.runCheckpointCommand(ctx, "close"); err != nil {
		return err
	}
	p.closed = true
	p.detached.checkpoint = nil
	return nil
}

// checkpointStoreUnchanged is the exit code of osdCheckpointScript for a
// restore that ended before it touched the live store.
const checkpointStoreUnchanged = 75

// The upper bound is deliberately conservative: logical file size plus one
// 4096-byte allocation allowance per entry. No hard links, special files or
// symlinks are copied. A restore makes one staging copy before swapping only
// the selected OSD directory. Owned paths are generated, never caller inputs.
// A restore that fails while the live store is still in place, up to a first
// rename that changed nothing, exits with checkpointStoreUnchanged.
const osdCheckpointScript = `import os,stat,subprocess,sys,shutil,traceback
op,store,saved,budget=sys.argv[1:]; budget=int(budget)
stage=saved+'.stage'; old=saved+'.old'
def remove(path):
 if os.path.lexists(path):
  if not stat.S_ISDIR(os.lstat(path).st_mode): raise RuntimeError('owned checkpoint path is not a directory')
  shutil.rmtree(path)
def check(root):
 total=4096
 if not stat.S_ISDIR(os.lstat(root).st_mode): raise RuntimeError('store is not a directory')
 for base,dirs,files in os.walk(root,followlinks=False):
  for name in dirs+files:
   p=os.path.join(base,name); s=os.lstat(p)
   if not (stat.S_ISDIR(s.st_mode) or stat.S_ISREG(s.st_mode)) or s.st_nlink>1 and stat.S_ISREG(s.st_mode): raise RuntimeError('store contains a link or special file')
   total+=4096+(s.st_size if stat.S_ISREG(s.st_mode) else 0)
   if total>budget: raise RuntimeError('checkpoint logical-byte budget exceeded')
 if total>budget: raise RuntimeError('checkpoint logical-byte budget exceeded')
def copy(source,target):
 check(source)
 subprocess.run(['cp','-a','--sparse=always','--reflink=never','--',source,target],check=True)
 check(target)
if op=='create':
 if os.path.lexists(saved): raise RuntimeError('checkpoint destination already exists')
 copy(store,saved)
elif op=='restore':
 touched=False
 try:
  check(saved); remove(stage); copy(saved,stage); remove(old)
  # Retain the original directory until the replacement has its final name.
  if os.path.lexists(store):
   live=os.lstat(store); touched=True
   try: os.rename(store,old)
   except OSError:
    now=os.lstat(store)
    touched=os.path.lexists(old) or (now.st_dev,now.st_ino)!=(live.st_dev,live.st_ino)
    raise
 except Exception:
  if touched: raise
  traceback.print_exc()
  shutil.rmtree(stage,ignore_errors=True)
  sys.exit(75)
 os.rename(stage,store)
 remove(old)
elif op=='close':
 for path in (stage,old,saved): remove(path)
else: raise RuntimeError('unknown checkpoint operation')
`
