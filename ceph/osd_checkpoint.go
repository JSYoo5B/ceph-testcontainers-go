package ceph

import (
	"context"
	_ "embed"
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
	if d.checkpoint != nil {
		return nil, invalidRequest("a checkpoint already owns this detached OSD")
	}
	if err := d.checkpointTarget(ctx, nil); err != nil {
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
	if err := p.detached.checkpointTarget(ctx, p); err != nil {
		return err
	}
	if err := p.settleCheckpointCommand(ctx); err != nil {
		return err
	}
	// Publish before dispatch: even a lost exec response may have renamed a
	// store, so cancellation cannot make the detached handle reopenable.
	interrupted := p.restoring
	p.restoring = true
	if err := p.dispatchCheckpointCommand(ctx, "restore"); err != nil {
		var exit *NativeFailure
		if errors.As(err, &exit) && exit.ExitCode == checkpointStoreUnchanged {
			p.restoring = interrupted
		}
		return err
	}
	// The restore command replaced the directory, so the store that
	// checkpointTarget read is gone.
	store, err := c.fleet.stores.retainedStore(ctx, p.detached.id)
	if err != nil {
		return err
	}
	if changed := checkpointChangedFiles(p.detached.store, store); changed != "" {
		return invalidRequest("restored OSD identity differs from the detached generation: %s", changed)
	}
	if err := c.osdFleet().checkRetainedRegistration(ctx, p.detached, store); err != nil {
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
	// Not lockTopologyStep: Close also works on a terminated cluster.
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

// checkpointChangedFiles is changedFiles without the block file, which a
// restore replaces.
func checkpointChangedFiles(detached, store osdStoreIdentity) string {
	store.block = detached.block
	return detached.changedFiles(store)
}

// checkpointTarget checks the retained generation and the native registration
// before p is restored, or before a checkpoint is created when p is nil. It
// reads the store at most once.
//
// A new checkpoint needs the whole store as it was detached. A restore accepts
// another block file, because it replaces the one that an offline tool may have
// changed. A retry of an interrupted restore cannot demand a complete on-disk
// store: its checkpoint still supplies that generation's original identity.
// The caller holds Container.mu.
func (d *DetachedOSD) checkpointTarget(ctx context.Context, p *OSDCheckpoint) error {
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
	if p != nil && p.restoring {
		if err := c.fleet.stores.volumeStorage().check(ctx); err != nil {
			return err
		}
		// Registration checks still precede retry mutation, independently of
		// the on-disk store that an interrupted swap may have left incomplete.
		return d.checkpointRegistration(ctx)
	}
	if p == nil {
		return c.osdFleet().reopenPreflight(ctx, d)
	}
	// An offline tool may have changed the store since the checkpoint.
	store, err := c.fleet.stores.retainedStore(ctx, d.id)
	if err != nil {
		return err
	}
	if changed := checkpointChangedFiles(d.store, store); changed != "" {
		return invalid(fmt.Errorf("retained OSD identity changed since detach: %s", changed))
	}
	return c.osdFleet().checkRetainedRegistration(ctx, d, store)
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

// runCheckpointCommand settles the previous command and runs the next one under
// the startup timeout. The caller holds Container.mu.
func (p *OSDCheckpoint) runCheckpointCommand(ctx context.Context, operation string) error {
	if err := p.settleCheckpointCommand(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.detached.cluster.settings.startupTimeout)
	defer cancel()
	return p.dispatchCheckpointCommand(ctx, operation)
}

// dispatchCheckpointCommand runs one step of the copy protocol. The caller
// holds Container.mu, has settled the previous command and bounds ctx.
func (p *OSDCheckpoint) dispatchCheckpointCommand(ctx context.Context, operation string) error {
	c := p.detached.cluster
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
//
//go:embed internal/scripts/osd_checkpoint.py
var osdCheckpointScript string
