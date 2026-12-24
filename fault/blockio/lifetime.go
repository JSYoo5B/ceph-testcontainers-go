package blockio

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Terminate restores the owned table, excludes cluster claims and all device
// openers/I/O, then releases mapping, loop, file and keeper in that order.
// Terminate the attached cluster first. A failure retains remaining resources
// and the same handle for retry; it never forces a busy or foreign mapping.
//
//purpose:condition,lifetime
func (b *Container) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	opts = append([]testcontainers.TerminateOption{testcontainers.StopTimeout(time.Second)}, opts...)
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
		return err
	}
	defer b.mu.Unlock()
	if b.released {
		return nil
	}
	b.closing = true
	// Each phase owns one resource, returns at once when that resource is
	// already released, and keeps its confirmed transitions for a retry.
	phases := []func(context.Context) error{
		b.settleCreation,        // creation: withdraw unstarted dispatch, read the build receipt
		b.recoverFailedCreation, // creation: adopt what a failed build created
		b.releaseMapping,        // mapping: restore the table, exclude consumers, remove the node
		b.releaseLoop,           // loop: confirm the detach
		b.unlinkBacking,         // backing: unlink the file
		func(ctx context.Context) error { return b.removeKeeper(ctx, opts...) },
		b.releaseClaim, // claim: forget the cluster's registration
	}
	for _, phase := range phases {
		if err := phase(ctx); err != nil {
			return err
		}
	}
	b.released = true
	if b.docker != nil {
		return b.docker.Close()
	}
	return nil
}

// ownsBacking reports a creation that was dispatched and whose device chain
// (mapping, loop and file) is not confirmed released.
func (b *Container) ownsBacking() bool { return b.creationSent && !b.backingReleased }

// settleCreation withdraws creation and detach dispatches that provably never
// started, then waits for the receipt of a dispatched creation. A build that
// never launched created nothing, so the device chain is released with it.
func (b *Container) settleCreation(ctx context.Context) error {
	if b.backingReleased {
		return nil
	}
	if err := b.withdrawUnstarted(ctx); err != nil {
		return err
	}
	if !b.creationSent {
		return nil
	}
	state, err := b.waitOwner(ctx, "inspect")
	if err != nil {
		return err
	}
	if state.Done == nil || !*state.Done {
		return errPending
	}
	if state.BuildNotLaunched {
		if b.ready || state.Error == "" || state.File != "" || state.Loop != "" {
			return failure(nil, "invalid failed build receipt; keeper retained")
		}
		b.backingReleased = true
	}
	return nil
}

// recoverFailedCreation adopts the file, loop and mapping that a failed
// creation still owns, so the later phases release exactly those.
func (b *Container) recoverFailedCreation(ctx context.Context) error {
	if !b.ownsBacking() || b.ready || b.mappingRemoved {
		return nil
	}
	file, err := b.owner(ctx, "file")
	if err != nil {
		return err
	}
	if file.Loop != "" {
		if err := b.acceptOwner(file); err != nil {
			return err
		}
	}
	view, err := b.observe(ctx)
	if err != nil {
		return err
	}
	if !view.Exists {
		b.mappingRemoved = true
		return nil
	}
	if !b.adoptLinear(view) {
		return failure(nil, "partial creation has an unrecognized mapping; keeper retained")
	}
	return nil
}

// releaseMapping settles a sent removal, or restores the owned table,
// excludes the cluster's claims and every opener, and removes the mapping.
// Removal is confirmed by an absent node; an unknown removal is never sent
// again, and one that provably never ran is withdrawn and sent anew.
func (b *Container) releaseMapping(ctx context.Context) error {
	if !b.ownsBacking() || b.mappingRemoved {
		return nil
	}
	if b.removeSent {
		if err := b.settle(ctx); err != nil {
			if b.record.Unsettled == "" {
				b.removeSent = false
			}
			return err
		}
	}
	// settle withdraws a removal whose dispatch provably never ran.
	if b.removeSent {
		return b.confirmMappingRemoved(ctx, "mapping removal did not leave an absent node; retained")
	}
	if err := b.restore(ctx); err != nil {
		return err
	}
	if err := b.excludeConsumers(ctx); err != nil {
		return err
	}
	view, err := b.observe(ctx)
	if err != nil {
		return err
	}
	if verdict, detail := control.JudgeRelease(b.record, view); verdict != control.Releasable {
		var kind error
		if view.Open > 0 || len(view.InFlight) == 2 && (view.InFlight[0] > 0 || view.InFlight[1] > 0) {
			kind = ceph.ErrInvalidRequest
		}
		return failure(kind, "mapping retained: %s", detail)
	}
	b.removeSent = true
	if err := b.step(ctx, "remove", ""); err != nil {
		if b.record.Unsettled == "" {
			b.removeSent = false
		}
		return err
	}
	return b.confirmMappingRemoved(ctx, "mapping removal is not confirmed")
}

// excludeConsumers judges the attached cluster's device chain clear of
// claims before the mapping can be removed.
func (b *Container) excludeConsumers(ctx context.Context) error {
	if b.excluded || b.cluster == nil {
		return nil
	}
	outcome, detail := faulthook.JudgeDeviceChain(ctx, b.cluster, b.device, b.name, func(ctx context.Context) (faulthook.ChainEvidence, error) { return b.chainEvidence(ctx) })
	if outcome != faulthook.ChainClear {
		var kind error
		if outcome == "retain-claim" || outcome == "retain-busy" {
			kind = ceph.ErrInvalidRequest
		}
		return failure(kind, "device chain retained (%s): %s", outcome, detail)
	}
	b.excluded = true
	return nil
}

// confirmMappingRemoved records the mapping as removed once its node is
// absent; otherwise the mapping stays owned and refused reports why.
func (b *Container) confirmMappingRemoved(ctx context.Context, refused string) error {
	view, err := b.observe(ctx)
	if err != nil {
		return err
	}
	if view.Exists {
		return failure(nil, "%s", refused)
	}
	b.mappingRemoved = true
	return nil
}

// releaseLoop detaches the owned loop device after checking its identity and
// holders, and waits for the detach to be confirmed. An unknown detach is
// awaited, never sent again; a lazy detach keeps the backing and keeper.
func (b *Container) releaseLoop(ctx context.Context) error {
	if !b.ownsBacking() || b.loop.Loop == "" || b.loopReleased {
		return nil
	}
	if !b.detachSent {
		loop, err := b.control(ctx, "loopid", b.loop.Loop)
		if err != nil {
			return err
		}
		if ok, why := control.JudgeLoopRelease(b.loop, loop, nil); !ok {
			var kind error
			if loop.Error == "" && len(loop.Holders) > 0 {
				kind = ceph.ErrInvalidRequest
			}
			return failure(kind, "loop retained: %s", why)
		}
		b.detachID = randomID()
		b.detachSent = true
		if _, err := b.owner(ctx, "start-detach"); err != nil {
			b.detachStopped = stopped(err)
			return err
		}
	}
	detach, err := b.waitOwner(ctx, "detached")
	if err != nil {
		return err
	}
	if detach.Done == nil || !*detach.Done {
		return errPending
	}
	if detach.Error != "" {
		// Completion is confirmed for this attempt. A later retry must
		// recheck loop identity/holders before allocating a fresh ID;
		// pending or lazy attempts never reach this branch.
		b.detachSent = false
		return failure(ceph.ErrNativeFailure, "loop detach: %s", detach.Error)
	}
	if !detach.Detached {
		return failure(nil, "loop detach is still lazy; backing and keeper retained")
	}
	b.loopReleased = true
	return nil
}

// unlinkBacking removes the backing file and with it the last part of the
// device chain.
func (b *Container) unlinkBacking(ctx context.Context) error {
	if !b.ownsBacking() {
		return nil
	}
	removed, err := b.owner(ctx, "unlink")
	if err != nil {
		return err
	}
	if !removed.FileRemoved {
		return failure(nil, "backing file removal was not confirmed")
	}
	b.backingReleased = true
	return nil
}

// removeKeeper removes the keeper helper, or, when its startup reply was
// lost, the helper that carries this invocation's label. No creation command
// is sent before keeper startup is acknowledged.
func (b *Container) removeKeeper(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if b.Container != nil {
		if err := b.Container.Terminate(ctx, opts...); err != nil && !faulthook.OnlyMissingHostResource(err) {
			return servicehook.ClassifyExec(ctx, err)
		}
		return nil
	}
	if b.docker == nil {
		return nil
	}
	list, err := b.docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: make(mobycl.Filters).Add("label", ownerLabel+"="+b.name)})
	if err != nil {
		return faulthook.ClassifyDocker(ctx, err)
	}
	for _, item := range list.Items {
		if item.Labels[ownerLabel] != b.name {
			return failure(nil, "helper ownership differs")
		}
		if _, err := b.docker.ContainerRemove(ctx, item.ID, mobycl.ContainerRemoveOptions{Force: true}); err != nil && !faulthook.OnlyMissingHostResource(err) {
			return servicehook.ClassifyExec(ctx, err)
		}
	}
	return nil
}

// releaseClaim forgets the fault that the attached cluster registered for
// this handle.
func (b *Container) releaseClaim(ctx context.Context) error {
	if !b.registered {
		return nil
	}
	if err := faulthook.WithTopology(ctx, b.cluster, func() error { faulthook.Release(b.cluster, b.token); return nil }); err != nil {
		return err
	}
	b.registered = false
	return nil
}
