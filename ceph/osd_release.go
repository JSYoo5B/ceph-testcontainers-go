package ceph

import (
	"context"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// Release acknowledges a purge performed by the SUT and removes this owned
// OSD's container. It deletes the store except for WithFilesystemLimit.
// It never drains, marks out, reweights or purges
// an OSD. A fresh, valid OSDMap must contain no registration for its numeric
// ID; a down/out OSD or a replacement registration is refused.
//
// Container-local BlueStore, MemStore, WithInMemory, WithVolume and
// WithFilesystemLimit are supported. WithFilesystemLimit leaves the store
// and its keeper until cluster termination. Device-backed OSDs are refused
// before mutation because their devices belong to a separate lease.
// Remove performs the purge itself.
// Detach instead preserves the store and registration for Reopen.
//
// Once admitted, Release fences native commands and retains cleanup ownership
// until container termination and any required store deletion are confirmed. Retry an error
// with a fresh context, or terminate the cluster. AddOSD cannot reuse storage
// while cleanup is pending. A completed Release is an idempotent no-op, even
// after the numeric ID is reused; other stale or detached handles are refused.
// External registration or storage changes must not race Release: the topology
// lock serializes fixture operations, not commands issued outside the fixture.
// A launch without a confirmed container must be cleaned up by Terminate.
//
//purpose:lifetime
func (o *OSDContainer) Release(ctx context.Context) error {
	c, err := o.cluster("OSDContainer.Release")
	if err != nil {
		return err
	}
	return c.releaseOSD(ctx, o)
}

func (c *Container) releaseOSD(ctx context.Context, osd *OSDContainer) error {
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if osd.released {
		return nil
	}
	if c.closed {
		return errClusterTerminated
	}
	if err := c.fleet.osdHandles.current(osd); err != nil {
		return err
	}
	if osd.Container == nil {
		return invalidRequest("osd.%d has no confirmed container; terminate the cluster to settle partial startup", osd.ID)
	}
	if osd.detaching || (osd.removing && !osd.releasing) {
		return invalidRequest("osd.%d has an unfinished Remove or Detach", osd.ID)
	}
	if slices.Contains(c.fleet.deviceClaims.osds(), osd.ID) {
		return invalidRequest("Release does not support device-backed osd.%d; terminate the cluster before releasing its device lease", osd.ID)
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	fleet := c.osdFleet()
	if err := fleet.checkOSDReleased(ctx, osd); err != nil {
		return err
	}
	osd.releasing, osd.removing, osd.purged = true, true, true
	if osd.Container != nil {
		if err := c.native.fence(ctx, osd.GetContainerID()); err != nil {
			return fmt.Errorf("stop native commands for osd.%d: %w", osd.ID, err)
		}
	}
	return fleet.finishOSDRelease(ctx, osd)
}

// checkOSDReleased requires fresh absence, including on cleanup retries.
// The caller holds Container.mu. Failed reads never establish a purge.
func (f osdFleet) checkOSDReleased(ctx context.Context, osd *OSDContainer) error {
	if !naming.ValidUUID(osd.nativeUUID, naming.AnyNonNilUUID) {
		return invalidRequest("osd.%d registration UUID is unavailable", osd.ID)
	}
	dump, err := (osdMap{f.conn}).removalDump(ctx)
	if err != nil {
		return err
	}
	if _, exists := dump.osds[osd.ID]; exists {
		return invalidRequest("osd.%d is still registered; Release requires a completed external purge", osd.ID)
	}
	return nil
}

// finishOSDRelease keeps the descriptor until the supervised store deletion
// is settled. All callers hold Container.mu; no native mutation is issued.
func (f osdFleet) finishOSDRelease(ctx context.Context, osd *OSDContainer) error {
	if err := f.checkOSDReleased(ctx, osd); err != nil {
		return err
	}
	if osd.Container != nil {
		if err := osd.Terminate(ctx); !onlyMissingHostResource(err) {
			return fmt.Errorf("terminate osd.%d: %w", osd.ID, classifyDispatched(ctx, err))
		}
	}
	if err := f.checkOSDReleased(ctx, osd); err != nil {
		return err
	}
	if err := f.stores.discard(ctx, osd.ID); err != nil {
		return err
	}
	osd.released = true
	f.osdHandles.forget(osd.ID)
	return nil
}
