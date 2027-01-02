package mirror

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// AddDirectory registers an absolute CephFS path for snapshot mirroring. Ceph
// rejects overlapping paths. The path refers to the filesystem root, not a
// container mount point. Registration does not create the directory or data.
// After an uncertain removal of this path, retry once the path leaves the
// native policy. The original filesystem names and native identities must
// still match.
//
//purpose:construction,condition
func (mirror *Container) AddDirectory(ctx context.Context, directory string) error {
	directory, err := normalizeMirrorDirectory(directory)
	if err != nil {
		return err
	}
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	if mirror.directories.releasePending(directory) {
		if err := mirror.confirmDirectoryAbsent(ctx, directory); err != nil {
			return err
		}
		if mirror.directories.settleAbsent(directory) {
			mirror.unlistDirectory(directory)
		}
	}
	// Even an uncertain native re-add invalidates the old cycle receipt; it
	// does not establish new ownership or advance the registration generation.
	if r := mirror.ops.directoryRemoval; r != nil && r.terminal() && r.directory == directory {
		r.superseded = true
	}
	mirror.ops.supersedeDirectoryAddition(directory)
	if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "add", mirror.pair.sourceFilesystem, directory); err != nil {
		return fmt.Errorf("add CephFS mirror directory %q: %w", directory, err)
	}
	mirror.registerDirectory(directory, true)
	return nil
}

// RemoveDirectory stops tracking a path, preserving its source and destination
// data and snapshots. Daemon updates are asynchronous; inspect mirror daemon
// status before assuming in-flight synchronization has stopped.
//
// Success means Ceph accepted the policy change; a sync in progress can still
// finish. Use BeginDirectoryRemoval to prove that the daemons released the
// directory. A pending tracked removal of the same path is retried instead.
// The original filesystem names and native identities must still match.
// The native remove is sent only once every directory that the native policy
// tracks is mapped or stalled, which includes an earlier removed directory
// having left the policy; a policy that stays busy for two minutes fails the
// call before anything is sent. A remove
// that failed or lost its reply is never sent again: a later call returns a
// retryable error naming the native state while the policy still tracks the
// path, even mapped, and succeeds once the path has left it.
//
// Without fs snapshot mirror ls, the client needs rados to read the
// metadata pool. Missing known paths are checked with dirmap.
//
//purpose:condition,lifetime
func (mirror *Container) RemoveDirectory(ctx context.Context, directory string) error {
	directory, err := normalizeMirrorDirectory(directory)
	if err != nil {
		return err
	}
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardPendingAddition(); err != nil {
		return err
	}
	if r := mirror.ops.directoryRemoval; r != nil && r.directory == directory && !r.completed {
		if r.processQuiescenceAcknowledged {
			if !r.superseded && r.generation == mirror.directories.generation(directory) {
				return r.confirmAcknowledgedProcessPolicy(ctx)
			}
		} else {
			_, err := r.result(r.resumeRetained(ctx))
			return err
		}
	}
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	if mirror.directories.releasePending(directory) {
		// This request makes even a temporary rebalance removal permanent.
		mirror.directories.markReleasePending(directory)
		// An earlier remove of this path was sent without an acknowledged
		// reply. It is not sent again; the call completes once the path has
		// left the native policy.
		if err := mirror.confirmDirectoryAbsent(ctx, directory); err != nil {
			return fmt.Errorf("remove CephFS mirror directory %q: %w", directory, err)
		}
	} else {
		if err := mirror.waitNativePolicyIdle(ctx); err != nil {
			return fmt.Errorf("remove CephFS mirror directory %q: %w", directory, err)
		}
		if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
			return err
		}
		mirror.ops.supersedeDirectoryAddition(directory)
		mirror.directories.markReleasePending(directory)
		if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "remove", mirror.pair.sourceFilesystem, directory); err != nil {
			return fmt.Errorf("remove CephFS mirror directory %q: %w", directory, err)
		}
	}
	mirror.forgetDirectory(directory)
	return nil
}

// RebalanceDirectories explicitly redistributes this fixture's directory
// policies among its current running daemons. It unregisters only owned paths,
// waits until the native MGR finishes releasing their assignments, and registers
// the same paths again. Files, snapshots, peer and auth entities are preserved.
// Replication of these paths pauses during reconciliation; this is a fixture
// operation, distinct from native daemon failure recovery. It can be used after
// AddDaemon because affected MGRs fail to reshuffle already-assigned paths
// when another live daemon joins. Paths are removed one at a time while the
// native policy is idle, because removals sent back to back can deadlock the
// MGR's mirroring module.
// Every current member must be running; remove stopped members first. Intended
// membership is retained on partial CLI failure so a fresh-context retry can
// recover. If rebalance's own temporary remove loses its reply, retry once
// that path leaves the native policy. A path pending an explicit RemoveDirectory
// is excluded from rebalance while still tracked and forgotten once absent.
// The other owned paths can be redistributed when the native policy is idle.
// Caller-added policies and other filesystems are not modified. Each native
// change requires the original filesystem names and identities to match.
//
// The deadlock: the MGR's mirroring module holds its policy lock while a
// removal waits for a RADOS write, and the acknowledgement of an earlier
// release, which needs that lock, runs on the same librados callback strand, so
// with Ceph 20.2.4 and 19.2.5 fs snapshot mirror remove, ls, dirmap and show
// distribution stop answering for the filesystem until the active MGR restarts
// (ceph mgr fail). The fixture removes a path only while every tracked
// directory is mapped (or stalled with no daemon running), here as in
// RemoveDirectory and BeginDirectoryRemoval; it cannot fence a
// daemon that joins, restarts or times out, or another client that changes
// directories meanwhile. Failover from a dead daemon to a survivor works
// without it.
//
// Without fs snapshot mirror ls, the client needs rados to read the
// metadata pool. Missing known paths are checked with dirmap.
//
//purpose:condition
func (mirror *Container) RebalanceDirectories(ctx context.Context) error {
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if mirror.peer.id == "" {
		return servicehook.Invalid(errors.New("CephFS mirror is not initialized"))
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	if len(mirror.directories.pendingRelease) != 0 {
		tracked, err := mirror.nativePolicyDirectories(ctx)
		if err != nil {
			return err
		}
		if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
			return err
		}
		for directory := range mirror.directories.pendingRelease {
			if !slices.Contains(tracked, directory) {
				mirror.forgetDirectory(directory)
			}
		}
	}
	directories := mirror.directories.rebalancePaths()
	if len(directories) == 0 {
		return nil
	}
	if err := mirror.roster.requireRunning("CephFS directory rebalance"); err != nil {
		return err
	}
	if err := mirror.waitForDaemonRegistrations(ctx, len(mirror.roster.daemons)); err != nil {
		return err
	}
	pending := mirror.directories.rebalanceReleaseSet()
	return rebalanceCephFSMirrorDirectories(ctx, directories, mirror.nativePolicyDirectories, mirror.nativePolicyState,
		func(commandCtx context.Context, operation, directory string) error {
			if err := mirror.confirmDirectoryFilesystems(commandCtx); err != nil {
				if operation == "remove" {
					delete(pending, directory) // the helper recorded intent, but no remove was sent
				}
				return err
			}
			mirror.ops.supersedeDirectoryAddition(directory)
			_, err := mirror.pair.source.Ceph(commandCtx, "fs", "snapshot", "mirror", operation, mirror.pair.sourceFilesystem, directory)
			if err == nil && operation == "add" {
				mirror.registerDirectory(directory, false)
			}
			return err
		}, pending, 500*time.Millisecond)
}

func (mirror *Container) originalDirectoryFilesystemNames() bool {
	return mirror.pair.sourceFilesystem != "" && mirror.pair.destinationFilesystem != ""
}

func (mirror *Container) confirmDirectoryFilesystems(ctx context.Context) error {
	if !mirror.originalDirectoryFilesystemNames() || !mirror.pair.identityConfirmed || mirror.pair.source == nil || mirror.pair.destination == nil {
		return cephFSObserveGuard("CephFS mirror original directory filesystem descriptors or identities are unavailable or changed")
	}
	if err := mirror.checkCephFSOriginalFilesystemIdentities(ctx, "read original CephFS directory filesystem", "CephFS original directory filesystem or metadata pool identity differs"); err != nil {
		return err
	}
	if !mirror.originalDirectoryFilesystemNames() {
		return cephFSObserveGuard("CephFS mirror directory filesystem descriptors changed during confirmation")
	}
	return ctx.Err()
}

// confirmDirectoryAbsent checks the outcome of a previously dispatched remove
// before another explicit mutation of the same path.
func (mirror *Container) confirmDirectoryAbsent(ctx context.Context, directory string) error {
	tracked, err := readDirectoryPolicy(ctx, mirror.pair, "confirm directory absence", mirror.directories.known(directory))
	if err != nil {
		return err
	}
	if tracked[directory] {
		return uncertainRemoval(ctx, mirror, directory)
	}
	return mirror.confirmDirectoryFilesystems(ctx)
}

// directoryListCommand lists the directories of a filesystem's native
// mirroring policy. Reef 18.2.8 and Squid from 19.2.4 have it. No other
// command of the module reports the whole policy, including a removed
// directory that it still tracks until a daemon acknowledges the release.
var directoryListCommand = []string{"fs", "snapshot", "mirror", "ls"}

// nativePolicyDirectories lists the directories that the source filesystem's
// native mirroring policy tracks.
func (mirror *Container) nativePolicyDirectories(ctx context.Context) ([]string, error) {
	tracked, err := readDirectoryPolicy(ctx, mirror.pair, "list CephFS mirror directories", mirror.directories.known())
	if err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(tracked)), nil
}

// nativePolicyState returns the state of directory in the native mirroring
// policy, as readDirectoryMapping reads it, or an error matching
// fs.ErrNotExist once the policy no longer tracks it.
func (mirror *Container) nativePolicyState(ctx context.Context, directory string) (string, error) {
	mapping, err := readDirectoryMapping(ctx, mirror.pair, directory)
	return mapping.State, err
}

// waitNativePolicyIdle is the admission of a single native directory remove,
// as rebalanceCephFSMirrorDirectories admits each of its own: it waits until
// every directory that the native policy tracks is mapped or stalled. A
// directory being acquired, released or shuffled has a daemon acknowledgement
// on its way, and a directory removed earlier stays in the policy, unmapping,
// until its own acknowledgement and mapping removal are done; a remove sent
// meanwhile can deadlock the MGR's mirroring module. Container.mu is held.
func (mirror *Container) waitNativePolicyIdle(ctx context.Context) error {
	_, err := waitCephFSMirrorPolicyIdle(ctx, mirror.nativePolicyDirectories, mirror.nativePolicyState, 500*time.Millisecond)
	return err
}

// The intent slice is deliberately unchanged throughout partial mutation. A
// retry first drains whichever owned paths currently exist, then restores all.
//
// The native mirroring module holds its policy lock while a remove waits for
// a RADOS write, and that write's completion runs on the same librados
// callback strand as the acknowledgements of directory acquires and releases,
// which take the policy lock too. An acknowledgement that arrives during the
// wait blocks the strand, and the remove never returns. So each remove starts
// only while every tracked directory is idle, and the next waits until the
// previous directory has left the policy.
func rebalanceCephFSMirrorDirectories(ctx context.Context, intent []string, list func(context.Context) ([]string, error), state func(context.Context, string) (string, error), mutate func(context.Context, string, string) error, pending map[string]bool, interval time.Duration) error {
	for _, directory := range intent {
		current, err := waitCephFSMirrorPolicyIdle(ctx, list, state, interval)
		if err != nil {
			return err
		}
		if !slices.Contains(current, directory) {
			continue
		}
		if pending[directory] {
			// An earlier remove was sent and failed or lost its reply. A policy
			// that still tracks the path, even mapped, does not prove that the
			// MGR dropped it: it can still wait behind the module's policy lock.
			return fmt.Errorf("release owned CephFS mirror directory %q: %w: the native policy still tracks it", directory, errCephFSUncertainRemoval)
		}
		pending[directory] = true
		if err := mutate(ctx, "remove", directory); err != nil {
			return fmt.Errorf("release owned CephFS mirror directory %q: %w", directory, err)
		}
		if err := waitCephFSMirrorDirectoryReleased(ctx, list, directory, interval); err != nil {
			return err
		}
	}
	for _, directory := range intent {
		delete(pending, directory)
	}
	for _, directory := range intent {
		if err := mutate(ctx, "add", directory); err != nil {
			return fmt.Errorf("restore owned CephFS mirror directory %q: %w", directory, err)
		}
	}
	return nil
}

// waitCephFSMirrorPolicyIdle waits until no tracked directory has a policy
// action in flight and returns the tracked directories. A "stalled" directory
// waits for a daemon with no action pending. A directory that leaves the
// policy while it is inspected is idle and not returned, so a removal that
// completes meanwhile is not sent again. A wait whose context ends returns a
// cephFSPolicyBusyError once it has seen a busy directory, also when the
// context ended inside a query.
func waitCephFSMirrorPolicyIdle(ctx context.Context, list func(context.Context) ([]string, error), state func(context.Context, string) (string, error), interval time.Duration) ([]string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var last string
	failed := func(err error) error {
		if waitCtx.Err() == nil || last == "" {
			return err
		}
		if !errors.Is(err, waitCtx.Err()) {
			err = errors.Join(err, waitCtx.Err())
		}
		return &cephFSPolicyBusyError{last: last, cause: err}
	}
	for {
		current, err := list(waitCtx)
		if err != nil {
			return nil, failed(err)
		}
		busy := false
		tracked := make([]string, 0, len(current))
		for _, directory := range current {
			value, err := state(waitCtx, directory)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, failed(err)
			}
			if value != "mapped" && value != "stalled" {
				busy, last = true, directory+" is "+value
				break
			}
			tracked = append(tracked, directory)
		}
		if !busy {
			return tracked, nil
		}
		select {
		case <-waitCtx.Done():
			return nil, failed(waitCtx.Err())
		case <-time.After(interval):
		}
	}
}

// cephFSPolicyBusyError is an idle-policy wait that ended while the native
// policy was busy. last names the busy directory and its state as the wait
// last observed them.
type cephFSPolicyBusyError struct {
	last  string
	cause error
}

func (e *cephFSPolicyBusyError) Error() string {
	return fmt.Sprintf("wait for idle native CephFS mirror policy (%s): %v", e.last, e.cause)
}

func (e *cephFSPolicyBusyError) Unwrap() error { return e.cause }

// waitCephFSMirrorDirectoryReleased waits until the native policy no longer
// tracks directory: its release was acknowledged and its mapping removed.
func waitCephFSMirrorDirectoryReleased(ctx context.Context, list func(context.Context) ([]string, error), directory string, interval time.Duration) error {
	drainCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		current, err := list(drainCtx)
		if err != nil {
			return err
		}
		if !slices.Contains(current, directory) {
			return nil
		}
		select {
		case <-drainCtx.Done():
			return fmt.Errorf("wait for native CephFS mirror directory %q release: %w", directory, drainCtx.Err())
		case <-time.After(interval):
		}
	}
}
