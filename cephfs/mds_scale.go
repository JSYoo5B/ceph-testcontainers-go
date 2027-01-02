package cephfs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// ScaleMDS changes the active/standby daemon counts of this existing filesystem
// without recreating its pools or data. Active must be 1..256 and Standby must
// be non-negative. Additional MDSs preserve the initial customizers and affinity
// and start from the cluster's CephFS image; AddMDS starts one from another image.
// Ceph hands retired ranks back to standbys before this method stops surplus
// owned daemons. Ordinary standbys are removed before replay followers.
//
// The explicit topology request acknowledges Ceph's max_mds health-warning
// confirmation (--yes-i-really-mean-it) in this disposable fixture. Run scaling
// with healthy owned daemons and without concurrent external failure injection
// or FSMap edits. An error retains desired counts and every partial resource for
// cluster cleanup; it never deletes the filesystem, its pools or file data.
// Scaling to zero standby leaves the filesystem's replay preference unchanged.
// Growing the active ranks of a filesystem with standby replay turns
// allow_standby_replay off meanwhile; a scale that fails turns it on again, and
// the next one retries if that failed too.
// A wait of the scale that times out names the daemons that it last saw. A
// removed or recreated filesystem and a terminated cluster end it at once with
// ceph.ErrInvalidRequest.
//
//purpose:construction,condition
func (fs *Filesystem) ScaleMDS(ctx context.Context, active, standby int) (returnErr error) {
	if err := validateMDSCounts(active, standby); err != nil {
		return err
	}
	if fs == nil {
		return errNilCluster
	}
	return fs.fleet().scale(ctx, active, standby)
}

// scale is ScaleMDS for validated counts.
func (f mdsFleet) scale(ctx context.Context, active, standby int) (returnErr error) {
	if f.core.Cluster() == nil {
		return errNilCluster
	}
	c := f.core.Cluster()
	release, err := lockSetupThenTopology(ctx, c)
	if err != nil {
		return err
	}
	defer release()
	if *f.first == nil && f.mds.coldMDS != nil {
		servicehook.Unlock(c)
		return f.scaleColdMDS(ctx, active, standby, f.startMDS)
	}
	if err := f.checkScaleOwner(); err != nil {
		servicehook.Unlock(c)
		return err
	}
	desired := *f.config
	desired.ActiveMDS, desired.StandbyMDS = active, standby
	servicehook.Unlock(c)
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	status, err := f.checkScalable(ctx)
	if err != nil {
		return err
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	if err := f.checkScaleOwner(); err != nil {
		servicehook.Unlock(c)
		return err
	}
	*f.config = desired
	servicehook.Unlock(c)
	// A replay follower can replace only the rank it follows. Recycle followers
	// into ordinary standbys while growing ranks, then restore the preference.
	// The pause is recorded before its command, so that a lost reply restores
	// the preference too. A restore that fails is retried by the next scale.
	defer func() {
		if f.mds.replayPaused {
			returnErr = errors.Join(returnErr, f.restoreStandbyReplay(ctx))
		}
	}()
	if desired.StandbyReplay && active > status.MaxMDS {
		f.mds.replayPaused = true
		if _, err := c.Ceph(ctx, "fs", "set", f.core.Name(), "allow_standby_replay", "false"); err != nil {
			return fmt.Errorf("prepare replay followers for rank growth: %w", err)
		}
		if err := f.waitReplayFollowersStandby(ctx, status.MaxMDS); err != nil {
			return err
		}
	}
	if err := f.growMDSs(ctx, active+standby); err != nil {
		return err
	}
	if err := f.setMDSCounts(ctx, status.MaxMDS, active, standby); err != nil {
		return err
	}
	if err := f.retireSurplusMDSs(ctx, active, standby); err != nil {
		return err
	}
	if f.mds.replayPaused {
		if _, err := c.Ceph(ctx, "fs", "set", f.core.Name(), "allow_standby_replay", "true"); err != nil {
			return fmt.Errorf("restore cephfs standby replay: %w", err)
		}
		f.mds.replayPaused = false
	}
	return f.waitReady(ctx)
}

// checkScaleOwner refuses scaling a filesystem that is not an initialized,
// registered filesystem of a running cluster, or whose MDS replacement cohort
// is incomplete. Owner held: the caller holds the cluster mutex.
func (f mdsFleet) checkScaleOwner() error {
	if !f.core.Registered() || *f.first == nil || f.core.Native() == nil {
		return servicehook.Invalid(errors.New("cephfs must be an initialized filesystem owned by a running cluster"))
	}
	return f.completedMDSReplacementCohort()
}

// restoreStandbyReplay turns standby replay back on after a failed scale,
// with its own bound so that a cancelled scale still restores the preference.
func (f mdsFleet) restoreStandbyReplay(ctx context.Context) error {
	restoreCtx, restoreCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer restoreCancel()
	if _, err := f.core.Cluster().Ceph(restoreCtx, "fs", "set", f.core.Name(), "allow_standby_replay", "true"); err != nil {
		return fmt.Errorf("restore cephfs standby replay: %w", err)
	}
	f.mds.replayPaused = false
	return nil
}

// checkScalable is the preflight of ScaleMDS, run without the topology lock:
// the native pools still match, every owned MDS is active or a registered
// standby and every owned container is running. It returns the status the
// scale starts from.
func (f mdsFleet) checkScalable(ctx context.Context) (*FilesystemStatus, error) {
	if _, err := f.core.ReadNativePools(ctx); err != nil {
		return nil, err
	}
	status, err := f.status(ctx)
	if err != nil {
		return nil, err
	}
	daemons, err := f.mdsSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	if !cephFSMDSSettled(status, status.MaxMDS, len(daemons)) {
		return nil, servicehook.Invalid(errors.New("cephfs owned MDSs must be active or registered standbys before scaling"))
	}
	for _, daemon := range daemons {
		state, err := daemon.State(ctx)
		if err != nil {
			return nil, fmt.Errorf("inspect mds.%s before scaling: %w", daemon.ID, faulthook.ClassifyDocker(ctx, err))
		}
		if state == nil || !state.Running {
			return nil, servicehook.Invalid(fmt.Errorf("mds.%s is not running; restore it before scaling", daemon.ID))
		}
	}
	return status, nil
}

// waitReplayFollowersStandby waits, after standby replay was turned off,
// until every replay follower has become an ordinary standby, so that growing
// ranks can use them. ScaleMDS restores the preference.
func (f mdsFleet) waitReplayFollowersStandby(ctx context.Context, maxMDS int) error {
	if err := f.pollStatus(ctx, func(current *FilesystemStatus) error {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if len(current.StandbyReplay) != 0 || !cephFSMDSSettled(current, maxMDS, len(daemons)) {
			return fmt.Errorf("cephfs %q still has replay followers or unsettled MDSs: %s, owned MDSs=%d", f.core.Name(), describeMDSs(current), len(daemons))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("wait for replay followers to become standbys: %w", err)
	}
	return nil
}

// growMDSs starts owned MDSs until the filesystem owns want of them. Setup
// held: the caller holds setupMu, which startMDS requires.
func (f mdsFleet) growMDSs(ctx context.Context, want int) error {
	for {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if len(daemons) >= want {
			return nil
		}
		if err := f.startMDS(ctx); err != nil {
			return fmt.Errorf("add cephfs MDS while scaling: %w", err)
		}
	}
}

// setMDSCounts sets max_mds (when it changes) and standby_count_wanted, then
// waits for the rank handoff. A retiring rank passes through up:stopping
// before it respawns as standby. Active count alone would miss that
// transition; every owned daemon is accounted for before any surplus
// candidate is selected for retirement.
func (f mdsFleet) setMDSCounts(ctx context.Context, maxMDS, active, standby int) error {
	if maxMDS != active {
		if _, err := f.core.Cluster().Ceph(ctx, "fs", "set", f.core.Name(), "max_mds", strconv.Itoa(active), "--yes-i-really-mean-it"); err != nil {
			return fmt.Errorf("scale cephfs active ranks: %w", err)
		}
	}
	if _, err := f.core.Cluster().Ceph(ctx, "fs", "set", f.core.Name(), "standby_count_wanted", strconv.Itoa(standby)); err != nil {
		return fmt.Errorf("scale cephfs standby count: %w", err)
	}
	if err := f.pollStatus(ctx, func(status *FilesystemStatus) error {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if !cephFSMDSSettled(status, active, len(daemons)) {
			return fmt.Errorf("cephfs %q has not handed off its ranks: %s, owned MDSs=%d", f.core.Name(), describeMDSs(status), len(daemons))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("wait for cephfs rank handoff: %w", err)
	}
	return nil
}

// retireSurplusMDSs retires safely registered owned standbys until the
// filesystem owns active+standby MDSs. Setup held: the caller holds setupMu,
// which retireMDS requires.
func (f mdsFleet) retireSurplusMDSs(ctx context.Context, active, standby int) error {
	for {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if len(daemons) <= active+standby {
			return nil
		}
		status, err := f.status(ctx)
		if err != nil {
			return err
		}
		candidate := cephFSMDSRetirementCandidate(status, daemons, active)
		if candidate == nil {
			return errors.New("no safely registered owned standby is available for cephfs scale-down")
		}
		if err := f.retireMDS(ctx, *candidate); err != nil {
			return err
		}
	}
}
