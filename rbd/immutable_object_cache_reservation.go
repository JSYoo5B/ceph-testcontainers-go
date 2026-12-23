package rbd

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdcache"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// immutableCacheOutcome says who owns the partial state of a startup step.
type immutableCacheOutcome int

const (
	// cacheStepDone means the step completed and the lease owns its state.
	cacheStepDone immutableCacheOutcome = iota
	// cacheStepRefused means the step owns nothing: the caller gets no lease.
	cacheStepRefused
	// cacheStepUnsettled means a reply was lost and the dispatch may still
	// arrive: the caller keeps the lease so that Restore fences it.
	cacheStepUnsettled
	// cacheStepRollback means the lease owns partial state that startup
	// restores within its rollback budget.
	cacheStepRollback
)

// immutableCacheRemoval is a cleanup operation's verified report: removed is
// set when the operation proved and finished its removal, held names a public
// entry that a remove retained.
type immutableCacheRemoval struct {
	removed bool
	held    string
}

// immutableCacheRemover runs one cleanup operation of a lease, fenced against
// a late dispatch of the previous one.
type immutableCacheRemover func(ctx context.Context, op string, args ...string) (immutableCacheRemoval, error)

// immutableCacheReservation owns a lease's claim on the cache path and its two
// private reservation directories, from acquisition until the claim is
// dropped. It exists before any daemon and stays owned after the daemon's
// resources are removed. The daemon lifecycle never touches its state.
type immutableCacheReservation struct {
	client testcontainers.Container
	owner  string
	// path is the cache path, named in recovery diagnostics.
	path string
	// claim is the per-path claim link; control is the lease directory that
	// the claim names.
	claim, control string
	// existingPath means the cache directory existed before startup, so the
	// second reservation is authenticated against its identity and the stage
	// directory outlives a removed cache.
	existingPath bool
	// stage is the stage directory under the cache path's parent.
	stage string
	// directories are the reservations to acquire, in order.
	directories []string
	// reserved are the directories whose reserve was sent: owned once
	// confirmed, and released only after authentication otherwise.
	reserved []string
	// uncertain is a reserve without a terminal answer. Its unpublished seed
	// is never adopted as owned.
	uncertain string
	// marker is the supervisor marker of a claim or reserve whose reply was
	// lost; it is canceled before any later cleanup.
	marker string
	// released means the reservation directories were released; forgetting
	// their witnesses and dropping the claim remain.
	released bool
}

func newImmutableCacheReservation(client testcontainers.Container, owner, cachePath, claim, pidFile string, createdPath bool) immutableCacheReservation {
	stage := rbdcache.StageDirectory(cachePath, pidFile, createdPath)
	return immutableCacheReservation{
		client:       client,
		owner:        owner,
		path:         cachePath,
		claim:        claim,
		control:      pidFile + ".lease",
		existingPath: !createdPath,
		stage:        stage,
		directories:  rbdcache.Reservations(pidFile, stage),
	}
}

// acquire claims the cache path and reserves both directories. parentIdentity
// is the inspected identity of an existing cache directory.
func (r *immutableCacheReservation) acquire(ctx context.Context, parentIdentity string) (immutableCacheOutcome, error) {
	if outcome, err := r.claimPath(ctx); outcome != cacheStepDone {
		return outcome, err
	}
	for i, directory := range r.directories {
		var identity string
		if i == 1 && r.existingPath {
			identity = parentIdentity
		}
		if outcome, err := r.reserve(ctx, directory, identity); outcome != cacheStepDone {
			return outcome, err
		}
	}
	return cacheStepDone, nil
}

func (r *immutableCacheReservation) claimPath(ctx context.Context) (immutableCacheOutcome, error) {
	report, err := runImmutableCacheCommand(ctx, r.client, immutableCacheReserveLabel, 0, 0, "sh", "-c", immutableObjectCacheScript, r.owner, "claim", r.claim, r.control)
	switch {
	case err != nil:
		r.marker, _ = supervised.Unconfirmed(err)
		return cacheStepUnsettled, fmt.Errorf("claim immutable object cache path: %w", err)
	case report.TimedOut:
		return cacheStepRollback, errors.New("immutable object cache path claim timed out")
	case report.ExitCode == 0:
		return cacheStepDone, nil
	}
	out, err := immutableObjectCacheOp(ctx, r.client, r.owner, "claim-held", r.claim)
	if err != nil {
		return cacheStepRefused, err
	}
	held, err := parseImmutableObjectCacheFlag(out, "held")
	if err != nil {
		return cacheStepRefused, err
	}
	if held || report.ExitCode == 3 {
		return cacheStepRefused, immutableCacheConflict()
	}
	return cacheStepRefused, fmt.Errorf("claim immutable object cache path: %w", servicehook.NativeFailure("sh", report.ExitCode, nil, nil))
}

// reserve reserves one directory and confirms the reservation by reading its
// ownership back. A directory whose reserve was sent stays recorded for
// release unless the script refused it before creating anything.
func (r *immutableCacheReservation) reserve(ctx context.Context, directory, parentIdentity string) (immutableCacheOutcome, error) {
	report, err := runImmutableCacheCommand(ctx, r.client, immutableCacheReserveLabel, 0, 0, "sh", "-c", immutableObjectCacheScript, r.owner, "reserve", directory, parentIdentity)
	if err == nil && !report.TimedOut && report.ExitCode != 0 {
		if report.ExitCode == 3 {
			return cacheStepRollback, immutableCacheConflict()
		}
		r.reserved = append(r.reserved, directory)
		r.uncertain = directory
		if report.ExitCode == 4 || report.ExitCode == 5 || report.ExitCode == 6 {
			return cacheStepRollback, cacheRenameProbeError(directory, report)
		}
		return cacheStepRollback, fmt.Errorf("%s: %w", immutableCacheReserveLabel, servicehook.NativeFailure("sh", report.ExitCode, nil, nil))
	}
	r.reserved = append(r.reserved, directory)
	if err != nil {
		r.uncertain = directory
		r.marker, _ = supervised.Unconfirmed(err)
		return cacheStepUnsettled, fmt.Errorf("%s: %w", immutableCacheReserveLabel, err)
	}
	if report.TimedOut {
		r.uncertain = directory
		return cacheStepRollback, errors.New("immutable object cache lease reservation timed out")
	}
	out, err := immutableObjectCacheOp(ctx, r.client, r.owner, "confirm-reservation", directory)
	if err != nil {
		return cacheStepRollback, err
	}
	reserved, err := parseImmutableObjectCacheFlag(out, "reserved")
	if err != nil {
		return cacheStepRollback, err
	}
	if !reserved {
		return cacheStepRollback, immutableCacheConflict()
	}
	return cacheStepDone, nil
}

// settle cancels a claim or reserve whose reply was lost, so that its late
// dispatch cannot run after a cleanup or a retry. It deletes nothing.
func (r *immutableCacheReservation) settle(ctx context.Context) error {
	if r.marker == "" {
		return nil
	}
	if err := supervised.Cancel(ctx, r.client, immutableCacheReserveLabel, r.marker); err != nil {
		return err
	}
	r.marker = ""
	return nil
}

// release authenticates and releases the reservation directories once.
// cacheRemoved means the daemon's cache resources are gone, so a stage
// directory of an existing cache path may already be absent.
func (r *immutableCacheReservation) release(ctx context.Context, remove immutableCacheRemover, cacheRemoved bool) error {
	if r.released {
		return nil
	}
	var absentStage string
	if cacheRemoved && r.existingPath {
		absentStage = r.stage
	}
	const op = "release-reservation"
	report, err := remove(ctx, op, append([]string{r.uncertain, absentStage}, r.reserved...)...)
	if err != nil {
		return err
	}
	if !report.removed {
		if r.uncertain != "" {
			return fmt.Errorf("restore immutable cache: could not authenticate reservation %s or its unpublished seed %s.pending-%s; preserve any replacement and inspect before retrying", r.uncertain, r.uncertain, r.owner)
		}
		return r.unverified(op)
	}
	r.released = true
	return nil
}

// forget removes the independent witnesses of the released reservations.
func (r *immutableCacheReservation) forget(ctx context.Context, remove immutableCacheRemover) error {
	return r.confirm(ctx, remove, "forget-reservation", r.reserved...)
}

// unclaim drops the cache path claim and the lease directory it names.
func (r *immutableCacheReservation) unclaim(ctx context.Context, remove immutableCacheRemover) error {
	return r.confirm(ctx, remove, "unclaim", r.claim, r.control)
}

func (r *immutableCacheReservation) confirm(ctx context.Context, remove immutableCacheRemover, op string, args ...string) error {
	report, err := remove(ctx, op, args...)
	if err != nil {
		return err
	}
	if !report.removed {
		return r.unverified(op)
	}
	return nil
}

// unverified reports a cleanup operation that could not prove ownership, with
// the cache path and reservations to inspect before a retry.
func (r *immutableCacheReservation) unverified(op string) error {
	return fmt.Errorf("remove the immutable object cache files: %s could not verify ownership; inspect the cache path %s and reservations %s before retrying", op, r.path, strings.Join(r.reserved, ", "))
}
