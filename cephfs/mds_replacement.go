package cephfs

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// A receipt belongs to one original stopped descriptor. Creation confirmation
// and operation completion are different: every attempted error is cleanup-only.
type cephFSMDSReplacement struct {
	name      string
	daemon    *MDS
	identity  *cephFSMDSIdentity
	scope     *mdsmap.Scope
	completed bool
}

// AddReplacement is StartReplacement without options.
//
// Deprecated: As of v1.5.0, use StartReplacement, which can also start the new
// MDS from another image.
//
//purpose:construction,condition
func (stopped *MDS) AddReplacement(ctx context.Context) (*MDS, error) {
	return stopped.StartReplacement(ctx)
}

// StartReplacement starts a new indexed MDS for the filesystem of this stopped
// MDS, its sole original member, preserving its pools, data and desired one-active/zero-standby
// policy. The old name must already be globally absent and rank zero failed;
// native failure is caller-controlled. No native fail, auth deletion or old CID
// removal is performed. Once the new rank is ready, MDS.RemoveStopped can retire
// the original old container using the new healthy survivor.
//
// Any failure after the auth/start attempt leaves this request cleanup-only,
// including its use as typed scaling/retirement authority.
// A nonnil result remains owned even on error. Retrying the original or an exact
// copied handle never implicitly starts another daemon or completes a partial
// request. A completed retry reattests and returns only the exact new handle.
// A retry that names an image other than the replacement's is refused with
// ceph.ErrInvalidRequest and returns that handle too.
//
// The new MDS starts from the image of the stopped one unless
// MDSOptions.WithImage names another. It can take the rank only if it knows
// every compat feature that the filesystem has recorded.
//
// Direct Start/Stop, native policy/failure edits and exported-field edits must
// not run concurrently. Native name/GID and original Docker CID are independent
// evidence; this method does not establish process-to-GID attribution.
//
// Without a standby, Ceph can keep a dead daemon registered as laggy; fail its
// GID explicitly with ceph mds fail <gid> before calling it. Do not start, stop
// or fail daemons by hand while it runs.
//
//purpose:construction,condition
func (stopped *MDS) StartReplacement(ctx context.Context, opts ...MDSOptions) (*MDS, error) {
	if stopped == nil || stopped.identity == nil || stopped.identity.fleet.core == nil {
		return nil, errMDSUnavailable
	}
	fleet := stopped.identity.fleet
	if fleet.core.Cluster() == nil {
		return nil, errNilCluster
	}
	options, err := resolveMDSOptions(opts)
	if err != nil {
		return nil, err
	}
	return fleet.addMDSReplacement(ctx, stopped, options, fleet.startService)
}

// Admission evidence expires across daemon startup. Each observation must
// attest the owner and current native topology again before accepting a
// replacement, since the FSMap can change between polls.
func (f mdsFleet) addMDSReplacement(parent context.Context, stopped *MDS, options MDSOptions, start mdsStarter) (*MDS, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if stopped == nil || stopped.identity == nil {
		return nil, errMDSUnavailable
	}
	c := f.core.Cluster()
	ctx, cancel := context.WithTimeout(parent, servicehook.StartupTimeout(c))
	defer cancel()
	release, err := lockSetupThenTopology(ctx, c)
	if err != nil {
		return nil, err
	}
	defer release()
	r, err := f.prepareMDSReplacement(ctx, stopped)
	if err != nil {
		if r != nil {
			return r.daemon, err
		}
		return nil, err
	}
	i := stopped.identity
	if r.completed {
		if image := r.identity.image; options.imageOr(image) != image {
			return r.daemon, servicehook.Invalid(errors.New("the MDS was already replaced from another image"))
		}
		ready, err := f.observeMDSReplacement(ctx, stopped, r)
		if err != nil || !ready {
			return r.daemon, clusterutil.OperationError(ctx, "reattest completed MDS replacement", err)
		}
		return r.daemon, nil
	}
	admit := func(ctx context.Context, name string) (testcontainers.Container, error) {
		return f.admitMDSReplacement(ctx, stopped, r, name)
	}
	published := func(daemon *MDS) {
		r.daemon, r.identity = daemon, daemon.identity
		daemon.identity.createdByReplacement = r
	}
	if !options.imageSet && i.image != "" {
		options = options.WithImage(i.image)
	}
	newDaemon, err := f.startMDSWithAdmission(ctx, start, options, admit, published)
	if err != nil {
		return newDaemon, clusterutil.OperationError(ctx, "start MDS replacement", err)
	}
	if newDaemon == nil || r.daemon != newDaemon || r.identity == nil {
		return newDaemon, errors.New("MDS replacement service returned no confirmed owned handle")
	}
	return newDaemon, f.completeMDSReplacement(ctx, stopped, r)
}

// prepareMDSReplacement is the part of addMDSReplacement that holds the
// cluster mutex: the caller took it, and it is released on every return. It
// returns the completed receipt of an earlier request, or a new receipt with
// the reserved name and the scope once the stopped original, the control and
// the native state admit a replacement. An earlier request that did not
// complete is refused, with its receipt.
func (f mdsFleet) prepareMDSReplacement(ctx context.Context, stopped *MDS) (*cephFSMDSReplacement, error) {
	c, i := f.core.Cluster(), stopped.identity
	defer servicehook.Unlock(c)
	if previous := i.replacement; previous != nil && !previous.completed {
		if err := f.checkOwnedMDS(stopped, i); err != nil {
			return previous, err
		}
		if err := f.checkMDSReplacementPartial(i, previous); err != nil {
			return previous, err
		}
		return previous, servicehook.Invalid(errors.New("attempted MDS replacement is cleanup-only"))
	}
	if err := f.checkMDSReplacementOwner(stopped, i, i.replacement); err != nil {
		return nil, err
	}
	if i.replacement != nil {
		return i.replacement, nil
	}
	control, err := c.ControlContainer(ctx)
	if err != nil || control == nil {
		return nil, clusterutil.OperationError(ctx, "select MDS replacement control", err)
	}
	if err := checkStoppedMDSCluster(ctx, f.core.Volumes(), i); err != nil {
		return nil, err
	}
	if missing, err := inspectStoppedMDS(ctx, i, false); err != nil || missing {
		return nil, clusterutil.OperationError(ctx, "inspect original MDS before replacement", err)
	}
	r := &cephFSMDSReplacement{name: f.mds.roster.nextID(f.core.Name())}
	if r.scope, _, err = f.readMDSReplacementScope(ctx, i, r); err != nil {
		return nil, err
	}
	if err := f.checkMDSReplacementAuth(ctx, control, r.name); err != nil {
		return nil, err
	}
	return r, nil
}

// admitMDSReplacement is the admission step of the replacement start. Owner
// held: the real starter owns c.mu here. It reattests the stopped original,
// the reserved name, the scope and the selected control's cluster, and
// records the reservation immediately before the reserved name and auth
// invocation. It returns the selected control so the first auth invocation
// cannot wait on another admission gate after receipt.
func (f mdsFleet) admitMDSReplacement(ctx context.Context, stopped *MDS, r *cephFSMDSReplacement, name string) (testcontainers.Container, error) {
	i := stopped.identity
	if name != r.name || i.replacement != nil {
		return nil, servicehook.Invalid(errors.New("original MDS replacement reservation changed"))
	}
	if err := f.checkMDSReplacementOwner(stopped, i, nil); err != nil {
		return nil, err
	}
	selected, err := f.core.Cluster().ControlContainer(ctx)
	if err != nil || selected == nil {
		return nil, clusterutil.OperationError(ctx, "select admitted MDS replacement control", err)
	}
	if err := checkStoppedMDSCluster(ctx, f.core.Volumes(), i); err != nil {
		return nil, err
	}
	if missing, err := inspectStoppedMDS(ctx, i, false); err != nil || missing {
		return nil, clusterutil.OperationError(ctx, "reattest original stopped MDS", err)
	}
	scope, _, err := f.readMDSReplacementScope(ctx, i, r)
	if err != nil || !reflect.DeepEqual(scope, r.scope) {
		return nil, scopeChanged(ctx, "MDS replacement scope changed before startup", err)
	}
	if err := f.checkMDSReplacementAuth(ctx, selected, name); err != nil {
		return nil, err
	}
	if err := controlFSID(ctx, selected, i.fsid, "read selected MDS replacement cluster"); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	i.replacement = r // immediately before reserved name and auth invocation
	return selected, nil
}

// completeMDSReplacement waits until the new member holds the failed rank,
// confirms it a second time and only then, under the topology lock and after
// a final owner check, records the replacement as completed. Creation success
// alone is never enough to convert an attempted request to completed.
func (f mdsFleet) completeMDSReplacement(ctx context.Context, stopped *MDS, r *cephFSMDSReplacement) error {
	for {
		ready, err := f.observeMDSReplacement(ctx, stopped, r)
		if err != nil {
			return err
		}
		if ready {
			ready, err = f.observeMDSReplacement(ctx, stopped, r)
			if err != nil || !ready {
				return clusterutil.OperationError(ctx, "confirm MDS replacement", err)
			}
			if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
				return err
			}
			err = f.checkMDSReplacementOwner(stopped, stopped.identity, r)
			if err == nil {
				err = ctx.Err()
			}
			if err == nil {
				r.completed = true
			}
			servicehook.Unlock(f.core.Cluster())
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Creation confirmation is retained for exact cleanup ownership. It does not
// authorize typed retirement/scaling of an incomplete replacement operation.
// The core original-owner checker deliberately stays usable by observation.
func completedMDSReplacementAuthority(i *cephFSMDSIdentity) error {
	if i != nil && (i.createdByReplacement != nil && !i.createdByReplacement.completed || i.replacement != nil && !i.replacement.completed) {
		return servicehook.Invalid(errors.New("attempted MDS replacement is cleanup-only"))
	}
	return nil
}

// Owner held. Untouched ordinary/cold publications have no replacement receipt.
func (f mdsFleet) completedMDSReplacementCohort() error {
	for _, daemon := range f.mds.roster.members() {
		if daemon != nil {
			if err := completedMDSReplacementAuthority(daemon.identity); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkMDSReplacementOwner checks, with the owner lock held, that the stopped
// daemon is still this filesystem's created, registered and embedded MDS, as
// checkOwnedMDS does, and that the filesystem has the one-active,
// zero-standby policy a replacement requires. It does not run the stopped-MDS
// survivor checks.
func (f mdsFleet) checkMDSReplacementOwner(stopped *MDS, i *cephFSMDSIdentity, r *cephFSMDSReplacement) error {
	if err := f.checkOwnedMDS(stopped, i); err != nil {
		return err
	}
	if f.config.ActiveMDS != 1 || f.config.StandbyMDS != 0 || f.config.StandbyReplay {
		return servicehook.Invalid(errors.New("MDS replacement requires one active MDS, zero standbys and no standby replay"))
	}
	if i.removalAttempted && !i.removed {
		return servicehook.Invalid(errors.New("original MDS record has an unfinished removal"))
	}
	if i.removed && (r == nil || !r.completed) {
		return servicehook.Invalid(errors.New("original MDS container was already removed"))
	}
	if r == nil {
		if !f.rosterIs(i.descriptor) {
			return servicehook.Invalid(errors.New("MDS replacement requires a roster with only the original member"))
		}
		return nil
	}
	if i.replacement != r {
		return servicehook.Invalid(errors.New("original MDS replacement receipt changed"))
	}
	if r.daemon == nil {
		return nil // useful nil partial retained only for cleanup-only error
	}
	if err := f.checkMDSReplacementHandle(i, r); err != nil {
		return err
	}
	if !r.identity.consistent(f) || r.identity.fsid != i.fsid {
		return servicehook.Invalid(errors.New("MDS replacement record has no confirmed start in the original cluster"))
	}
	return nil
}

// checkMDSReplacementPartial checks the retained handles of a request that did
// not complete. It never confirms a startup. Owner held.
func (f mdsFleet) checkMDSReplacementPartial(old *cephFSMDSIdentity, r *cephFSMDSReplacement) error {
	if r.daemon != nil {
		return f.checkMDSReplacementHandle(old, r)
	}
	if !f.rosterIs(old.descriptor) {
		return servicehook.Invalid(errors.New("MDS replacement roster changed"))
	}
	return nil
}

// checkMDSReplacementHandle refuses a started replacement that no longer
// matches its receipt r, and names the part that differs: the creation
// record, the exported handle, the container, the roster or the service
// registry. It accepts an unconfirmed start. Owner held.
func (f mdsFleet) checkMDSReplacementHandle(old *cephFSMDSIdentity, r *cephFSMDSReplacement) error {
	cohort := []*MDS{old.descriptor, r.daemon}
	if old.removed {
		cohort = cohort[1:]
	}
	switch {
	case !r.recordIntact(f, old):
		return servicehook.Invalid(errors.New("MDS replacement record changed"))
	case !r.identity.handleUnedited(r.daemon, f):
		return servicehook.Invalid(errors.New("MDS replacement handle differs from its record"))
	case !r.identity.containerIntact():
		return servicehook.Invalid(errors.New("MDS replacement container changed"))
	case !f.rosterIs(cohort...):
		return servicehook.Invalid(errors.New("MDS replacement roster changed"))
	case !f.registryHolds(r.identity):
		return servicehook.Invalid(errors.New("MDS replacement registry entry changed"))
	}
	return nil
}

// recordIntact reports whether the creation record of r's daemon still
// belongs to r, to f and to the filesystem identity of the stopped MDS old.
func (r *cephFSMDSReplacement) recordIntact(f mdsFleet, old *cephFSMDSIdentity) bool {
	i := r.identity
	return i != nil && r.daemon.identity == i && i.descriptor == r.daemon && i.createdByReplacement == r && i.name == r.name && i.fleet.core == f.core && i.native == old.native
}

// rosterIs reports whether the roster holds exactly want, in this order.
// Owner held.
func (f mdsFleet) rosterIs(want ...*MDS) bool {
	return slices.Equal(f.mds.roster.members(), want)
}

func (f mdsFleet) checkMDSReplacementAuth(ctx context.Context, control testcontainers.Container, name string) error {
	data, err := servicehook.Command(ctx, control, controlCeph("auth", "ls", "--format", "json")...)
	if err != nil {
		return clusterutil.OperationError(ctx, "check replacement MDS identity names", err)
	}
	return checkReservedMDSIdentity(ctx, data, name, "reserved replacement MDS identity already exists")
}

func (f mdsFleet) observeMDSReplacement(ctx context.Context, stopped *MDS, r *cephFSMDSReplacement) (bool, error) {
	c := f.core.Cluster()
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return false, err
	}
	defer servicehook.Unlock(c)
	i := stopped.identity
	if err := f.checkMDSReplacementOwner(stopped, i, r); err != nil {
		return false, err
	}
	if r.daemon == nil || r.identity == nil || !r.identity.confirmed {
		return false, servicehook.Invalid(errors.New("replacement service creation is unconfirmed"))
	}
	if err := checkStoppedMDSCluster(ctx, f.core.Volumes(), i); err != nil {
		return false, err
	}
	missing, err := inspectStoppedMDS(ctx, i, i.removed)
	if err != nil || missing != i.removed || i.removed && (!i.removalAttempted || i.scope == nil) {
		return false, clusterutil.OperationError(ctx, "reattest original replacement target CID", err)
	}
	info, err := r.identity.container.Inspect(ctx)
	if err != nil {
		return false, clusterutil.OperationError(ctx, "inspect original new MDS replacement", err)
	}
	if r.identity.container.GetContainerID() != r.identity.cid || !containerRunning(info, r.identity.cid) {
		return false, servicehook.Invalid(errors.New("original new MDS replacement is not running normally"))
	}
	scope, ready, err := f.readMDSReplacementScope(ctx, i, r)
	if err != nil || !reflect.DeepEqual(scope, r.scope) {
		return false, scopeChanged(ctx, "original MDS replacement scope changed", err)
	}
	if i.removed && !reflect.DeepEqual(i.scope, r.scope) {
		return false, servicehook.Invalid(errors.New("completed original MDS removal scope differs from replacement"))
	}
	if err := checkStoppedMDSCluster(ctx, f.core.Volumes(), i); err != nil {
		return false, err
	}
	if err := f.checkMDSReplacementOwner(stopped, i, r); err != nil {
		return false, err
	}
	return ready, ctx.Err()
}

// readMDSReplacementScope reads the native pools and the global map (two
// commands) and returns the decoded scope. The decoding itself is
// mdsmap.DecodeReplacement, a function of its arguments. Its callers hold the
// cluster mutex.
func (f mdsFleet) readMDSReplacementScope(ctx context.Context, old *cephFSMDSIdentity, r *cephFSMDSReplacement) (*mdsmap.Scope, bool, error) {
	pools, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return nil, false, clusterutil.OperationError(ctx, "read original MDS replacement pools", err)
	}
	data, err := f.core.Cluster().Ceph(ctx, "fs", "dump", "--format", "json")
	if err != nil {
		return nil, false, clusterutil.OperationError(ctx, "read original MDS replacement map", err)
	}
	native, err := f.nativePolicy(ctx, old.native, data)
	if err != nil {
		return nil, false, err
	}
	state, err := mdsmap.DecodeReplacement(data, mdsmap.ReplacementExpectation{
		OldName: old.name, Filesystem: f.core.Name(), ReservedName: r.name, WorkerExists: r.daemon != nil,
		Native: native, Pools: mdsMapPools(pools),
	})
	if mdsmap.IsRefusal(err) {
		return nil, false, servicehook.Invalid(err)
	}
	if err != nil {
		return nil, false, err
	}
	return state.Scope, state.Ready, ctx.Err()
}
