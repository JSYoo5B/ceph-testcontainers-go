package ceph

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
)

// nativeInvocation is one RunNativeCommand call, from its start until its
// command is known to have ended.
type nativeInvocation struct {
	owner  *Container
	target testcontainers.Container
	// targetID captures the Docker instance at admission rather than reading a
	// possibly mutable wrapper again while draining invocations.
	targetID string
	label    string
	cancel   context.CancelCauseFunc
	// stopCommand confirms that the command of marker no longer runs:
	// supervised.Cancel.
	stopCommand func(ctx context.Context, ctr testcontainers.Container, label, marker string) error
	// done is closed when the call has returned. It then has set marker if
	// it could not confirm that its command stopped.
	done   chan struct{}
	marker string
	// mu serializes stop.
	mu      sync.Mutex
	stopped bool
}

// newNativeInvocation is the invocation of one command in target, stopped by
// supervised.Cancel. targetID is the container instance the command
// addresses, which a fence names, or empty when no fence can name it.
func newNativeInvocation(owner *Container, target testcontainers.Container, targetID, label string, cancel context.CancelCauseFunc) *nativeInvocation {
	return &nativeInvocation{owner: owner, target: target, targetID: targetID, label: label,
		cancel: cancel, stopCommand: supervised.Cancel, done: make(chan struct{})}
}

// finishInvocation records how the registered inv ended, with marker set when
// its stop is unconfirmed, and releases what waits for its return.
func (c *Container) finishInvocation(inv *nativeInvocation, marker string, unconfirmed bool) {
	c.native.calls.finish(inv, marker, unconfirmed)
	close(inv.done)
}

// stop returns once the command can no longer run. The canceler confirms
// that inside the container, also for a command of an earlier instance of a
// restarted container. Only a removed container is confirmed from outside: an
// exec that Docker still starts would run in whatever instance runs then.
func (inv *nativeInvocation) stop(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &inv.mu); err != nil {
		return fmt.Errorf("stop %s: %w", inv.label, err)
	}
	defer inv.mu.Unlock()
	if inv.stopped {
		return nil
	}
	if err := inv.stopCommand(ctx, inv.target, inv.label, inv.marker); err != nil {
		stateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), nativeInspectTimeout)
		_, stateErr := inv.target.State(stateCtx)
		cancel()
		if !errdefs.IsNotFound(stateErr) {
			return safeNativeError(fmt.Errorf("stop %s: %w", inv.label, err))
		}
	}
	inv.stopped = true
	return nil
}

// nativeCommands owns the native-command state and the blocking half of its
// lifecycle: cancelling every call when the cluster terminates, fencing the
// calls of one removed target and waiting for cancelled calls to return.
// nativeState keeps the leaf-locked bookkeeping and never blocks while it
// holds its lock; these methods block and so live here, calling nativeState
// only for its bookkeeping. They take no other lock.
type nativeCommands struct {
	// calls is the bookkeeping of the running calls; see nativeState.
	calls nativeState
}

// cancelAll refuses new native commands, cancels the running
// ones and returns every tracked invocation. It takes only the native lock, so
// Terminate calls it before it waits for the cluster mutex, which an
// invocation's caller may hold.
func (n *nativeCommands) cancelAll() []*nativeInvocation {
	pending, clientCancel := n.calls.close()
	if clientCancel != nil {
		clientCancel()
	}
	for _, inv := range pending {
		inv.cancel(errNativeTerminated)
	}
	return pending
}

// stopAll refuses new native commands, cancels the running
// ones, waits until their calls have returned and stops the commands that
// they could not confirm as stopped. It keeps those it cannot stop and returns
// their errors.
func (n *nativeCommands) stopAll(ctx context.Context) []error {
	return n.waitStopped(ctx, n.cancelAll())
}

// fence closes admission and drains exactly one Docker instance before an OSD,
// MON, MGR or MDS removal or a MON replacement. It never closes native admission:
// unrelated targets and later distinct instances remain usable. An
// unconfirmed stop stays tracked and the fence remains for retry. The caller
// serializes the step under the cluster topology lock.
func (n *nativeCommands) fence(ctx context.Context, id string) error {
	if id == "" {
		return invalidRequest("fencing native commands needs an identified container")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pending := n.calls.fence(id)
	for _, inv := range pending {
		inv.cancel(errNativeTargetRemoved)
	}
	return errors.Join(n.waitStopped(ctx, pending)...)
}

func (n *nativeCommands) waitStopped(ctx context.Context, pending []*nativeInvocation) []error {
	var errs []error
	for _, inv := range pending {
		// A canceled call returns within its own stop budget.
		wait := time.NewTimer(NativeCommandStopTimeout + nativeInspectTimeout)
		select {
		case <-inv.done:
			wait.Stop()
		case <-wait.C:
			errs = append(errs, fmt.Errorf("%s did not return after its cancellation", inv.label))
			continue
		case <-ctx.Done():
			wait.Stop()
			errs = append(errs, fmt.Errorf("wait for %s: %w", inv.label, ctx.Err()))
			continue
		}
		if inv.marker == "" {
			continue
		}
		if err := inv.stop(ctx); err != nil {
			errs = append(errs, err)
			continue
		}
		n.calls.forget(inv)
	}
	return errs
}
