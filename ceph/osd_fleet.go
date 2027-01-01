package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// osdFleet runs the steps of an OSD's lifecycle: registration and storage,
// the launch recipe, start and bring-up, the removal preflight, drain, purge
// and retirement, the parking of a detached OSD and its reopen preflight and
// restart. It owns the OSD state those steps
// change (osdFleetState: the handle registry, the memory and volume storage,
// the device claims), held in Container.fleet, and binds it to what the steps
// read: the command transport, the settings, the run directory, the startup
// identity, the cluster facts and the cluster-wide launch recipe.
//
// Every method needs Container.mu held for the whole call, the lock that
// guards the registry, the storage and the claims, except startOSD and
// startOSDs: they run while the cluster is still being assembled or after the
// launch was prepared under the lock, and read only the launch they are
// given and the storage runner, which is set before the cluster is shared.
// Container keeps what decides whether a lifecycle step may run at all: the
// lifetime flags, the topology lock and the fencing of native calls.
type osdFleet struct {
	*osdFleetState
	conn     cephConn
	runDir   *runDirState
	startup  *startupIdentity
	settings options
	// owner is the cluster that the handles the fleet creates belong to; the
	// fleet records it in OSDContainer.owner and DetachedOSD.cluster and
	// calls nothing on it.
	owner           *Container
	facts           func() ClusterFacts
	keyArgs         func(CephxCipher) ([]string, error)
	launchRecipe    func(osd *OSDContainer, keyring []byte) *osdLaunchRecipe
	clearSocket     func(ctx context.Context, daemon string) error
	prepareCapacity func(context.Context, int) error
	// addStray records a control-container key file that registerOSD could
	// not remove for sure, for the auth ledger to remove later.
	addStray func(ctr testcontainers.Container, path string, copying bool)
}

// osdFleetState is the OSD state that osdFleet owns: the handle registry,
// the memory and volume storage and the device claims. Container holds it as
// the field fleet, whose whole value only osdFleet's constructor names
// (TestOwnerStatesAreNamedOnlyByTheirConstructors); Container.mu guards all
// of it.
type osdFleetState struct {
	// osdHandles is the OSD handle registry, owned and detached; see
	// osdRegistry.
	osdHandles osdRegistry
	// stores is the OSD memory and volume storage and its test seams; see
	// osdStorageState.
	//testdouble:nil-default-hook
	stores osdStorageState
	// deviceClaims is the cluster-wide claim table of the host block devices
	// of OSDs; see osdDeviceClaims. registerBlockDeviceOSD publishes the claim
	// of an OSD on a host block device.
	deviceClaims osdDeviceClaims
}

// osdFleet returns the fleet of the cluster's OSDs. The caller holds c.mu
// while it uses the fleet, except for the start steps described at osdFleet.
func (c *Container) osdFleet() osdFleet {
	return osdFleet{
		osdFleetState: &c.fleet, conn: c.conn(),
		runDir: &c.runDir, startup: &c.startup, settings: c.settings,
		owner: c, facts: c.staticFacts, keyArgs: c.generateKeyArgs, launchRecipe: c.newOSDLaunchRecipe, clearSocket: c.clearAdminSocket,
		addStray: c.addAuthStray, prepareCapacity: c.prepareOSDCapacity,
	}
}

// diagnosticOSDs passes each OSD container to add, for a diagnostics
// snapshot. The caller holds Container.mu.
func (f osdFleet) diagnosticOSDs(add func(role, name string, ctr testcontainers.Container)) {
	for id, osd := range f.osdHandles.each() {
		if osd != nil {
			add("osd", strconv.Itoa(id), osd.Container)
		}
	}
}

// terminateOSDs stops each OSD for Terminate, after the services, releases
// its device claim and forgets it once its container is gone. A failed stop
// keeps the OSD registered for a retry. The caller holds Container.mu.
func (f osdFleet) terminateOSDs(ctx context.Context, opts []testcontainers.TerminateOption) []error {
	var errs []error
	for id, osd := range f.osdHandles.each() {
		if osd.Container != nil {
			if err := osd.Terminate(ctx, opts...); !onlyMissingHostResource(err) {
				errs = append(errs, classifyDispatched(ctx, err))
				continue
			}
		}
		f.deviceClaims.release(id, osd.Container != nil)
		f.osdHandles.forget(id)
	}
	return errs
}

// AddOSD registers, formats and starts a new OSD, then waits for it to be up/in.
// With no argument the OSD takes the cluster defaults: host osd-ID under the
// default root and the essential image. OSDOptions values select an explicit
// logical CRUSH location (WithPlacement) or start this one OSD from another
// image (WithImage). Setting placement or image in more than one value
// returns ErrInvalidRequest even if the values agree. Omitted host names
// resolve to osd-ID. Logical hosts and racks are simulated placement
// domains on the same Docker engine, not physical failure domains.
//
// The context is checked first, then the assembled configuration is validated
// once before the topology lock is taken, before any
// OSD is registered and before any container exists. Topology operations are
// serialized. An OSD returned with an error is tracked for cleanup and may be
// inspected; no data is silently purged on failure. The image override is kept
// in the OSD's recipe for DetachedOSD.Reopen.
//
// If the reply of the registration is lost, also because ctx ended, AddOSD
// looks the new OSD up in the OSDMap for at most 10 seconds beyond ctx. An OSD
// it finds is returned with the error and has no container; remove it with
// OSDContainer.Remove, which needs another owned OSD with a container. Without
// one, add an OSD first or terminate the cluster. If the lookup cannot settle
// the outcome, the OSD is nil and the error says that the registration is
// unconfirmed.
//
//purpose:construction,condition
func (c *Container) AddOSD(ctx context.Context, configs ...OSDOptions) (*OSDContainer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan, err := composeOSDOptions(configs)
	if err != nil {
		return nil, err
	}
	config, err := normalizeOSDConfig(resolveOSDDefaults(c.settings, plan.placement))
	if err != nil {
		return nil, err
	}
	if err := c.settings.zones.checkOSDZone(config.Zone); err != nil {
		return nil, err
	}
	image := c.settings.essentialImage
	if plan.imageSet {
		image = plan.image
	}
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.settings.checkOSDFileCapacity(image, c.staticFacts().CephVersion); err != nil {
		return nil, err
	}
	launch, err := c.osdFleet().registerOSD(ctx, config, image, nil)
	if err != nil {
		return launch.osd, err
	}
	return launch.osd, c.osdFleet().bringUpOSD(ctx, launch, nil)
}

// bringUpOSD starts a registered OSD, waits until the OSDMap shows it up and
// in, and assigns its device class. A nonnil confirm checks the OSD that is up
// before anything changes it. The OSD stays owned when a step fails.
// The caller holds c.mu.
func (f osdFleet) bringUpOSD(ctx context.Context, launch osdLaunch, confirm func(context.Context) error) error {
	if err := f.startOSD(ctx, launch); err != nil {
		return err
	}
	if pending, err := (osdMap{f.conn}).waitUpPending(ctx, []int{launch.osd.ID}); err != nil {
		return withStartupContext(ctx, "readiness", err, osdStartupTargets([]osdLaunch{launch}, pending)...)
	}
	if confirm != nil {
		if err := confirm(ctx); err != nil {
			return err
		}
	}
	if err := (osdMap{f.conn}).assignDeviceClass(ctx, launch.osd); err != nil {
		return err
	}
	launch.osd.placementReady = true
	return nil
}

// osdLaunch is a registered, owned OSD and its immutable creation recipe.
// Copies share the recipe's single-attempt guard; they do not authorize replay.
type osdLaunch struct {
	osd    *OSDContainer
	recipe *osdLaunchRecipe
}

// osdRegistrationLookupTimeout bounds the lookup of an OSD whose osd new
// failed. It is independent of the caller's context, which may be the reason
// for the failure.
const osdRegistrationLookupTimeout = 10 * time.Second

// newOSDIdentity registers osdUUID with osd new from a key file in control
// that holds the cephx secret in keys, and returns the OSD's ID. registered is
// true with an error when osd new failed but the OSDMap lists osdUUID. The
// file is removed before the return; one whose removal fails, or whose copy
// Docker may still complete, is left to the auth ledger's stray removal.
func (f osdFleet) newOSDIdentity(ctx context.Context, control testcontainers.Container, osdUUID string, keys []byte) (id int, registered bool, err error) {
	keyPath := "/tmp/osd-" + osdUUID + ".json"
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyRotationCleanupTimeout)
		defer cancel()
		if _, err := command(cleanupCtx, control, "rm", "-f", keyPath); err != nil {
			f.addStray(control, keyPath, false)
		}
	}()
	if err := control.CopyToContainer(ctx, keys, keyPath, 0o600); err != nil {
		f.addStray(control, keyPath, true)
		return 0, false, fmt.Errorf("copy osd registration key: %w", classifyDispatched(ctx, err))
	}
	result, err := f.conn.ceph(ctx, "osd", "new", osdUUID, "-i", keyPath)
	var failure *NativeFailure
	exited := err == nil || errors.As(err, &failure)
	if err == nil {
		if id, err = strconv.Atoi(strings.TrimSpace(string(result))); err == nil {
			return id, true, nil
		}
		err = fmt.Errorf("parse osd ID %q: %w", result, err)
	}
	id, registered, lookupErr := (osdMap{f.conn}).findRegistration(ctx, osdUUID, exited)
	if lookupErr != nil {
		// The lookup's own deadline must not read as the caller's.
		err = fmt.Errorf("%w; the registration of OSD %s is unconfirmed: %v", err, osdUUID, lookupErr)
	}
	return id, registered, err
}

// findRegistration looks osdUUID up in the OSDMap after a failed osd new,
// also when ctx has ended. If the command exited, the first dump settles the
// outcome. Otherwise it can still run in the container, so an absent UUID is
// read again until the lookup's limit and is then an error.
func (om osdMap) findRegistration(ctx context.Context, osdUUID string, exited bool) (id int, found bool, err error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), osdRegistrationLookupTimeout)
	defer cancel()
	err = clusterutil.Poll(ctx, func() (bool, error) {
		dump, err := om.policyDump(ctx)
		if err != nil {
			return false, err
		}
		for _, osd := range dump.osds {
			if strings.EqualFold(osd.UUID, osdUUID) {
				id, found = osd.ID, true
				return true, nil
			}
		}
		if !exited {
			return false, errors.New("the OSDMap does not list it, but osd new may still run")
		}
		return true, nil
	})
	if found {
		// The limit can pass while the settling dump returns.
		return id, true, nil
	}
	return 0, false, err
}

// registerOSD allocates the next OSD ID with a new key and records the OSD in
// c.fleet.osdHandles before its container exists, so that Terminate owns it from then on.
// The caller holds c.mu and has normalized config. A nonnil buckets is the
// set of CRUSH host buckets that the caller created; registerOSD then also
// creates the OSD's host bucket in its location, so that the bucket IDs
// follow the registration order although the daemons boot concurrently. The
// returned launch.osd is nil when the error came before the registration or
// says that the registration is unconfirmed.
func (f osdFleet) registerOSD(ctx context.Context, config OSDConfig, image string, buckets map[string]bool) (osdLaunch, error) {
	for _, osd := range f.osdHandles.each() {
		if osd.purged || osd.purgeIssued {
			return osdLaunch{}, invalidRequest("finish removing osd.%d before adding another OSD", osd.ID)
		}
	}
	if err := f.validateOSDPlacement(config); err != nil {
		return osdLaunch{}, err
	}
	if err := ctx.Err(); err != nil {
		return osdLaunch{}, err
	}
	// Refuse an unsupported key type before allocating anything.
	generate, err := f.keyArgs(f.settings.auth.KeyType)
	if err != nil {
		return osdLaunch{}, err
	}
	if err := f.ensureOSDVolume(ctx); err != nil {
		return osdLaunch{}, err
	}
	if err := f.ensureOSDMemory(ctx); err != nil {
		return osdLaunch{}, err
	}
	osdUUID := uuid.NewString()
	control := f.conn.cliContainer()
	secret, err := command(ctx, control, generate...)
	if err != nil {
		return osdLaunch{}, err
	}
	keys, err := json.Marshal(map[string]string{"cephx_secret": strings.TrimSpace(string(secret))})
	if err != nil {
		return osdLaunch{}, err
	}
	id, registered, registerErr := f.newOSDIdentity(ctx, control, osdUUID, keys)
	if !registered {
		return osdLaunch{}, registerErr
	}
	if config.Host == "" {
		config.Host = fmt.Sprintf("osd-%d", id)
	}
	osd := &OSDContainer{ID: id, owner: f.owner, nativeUUID: osdUUID, placement: config, image: image}
	f.osdHandles.register(id, osd)
	launch := osdLaunch{osd: osd}
	if registerErr != nil {
		return launch, fmt.Errorf("register osd.%d: %w", id, registerErr)
	}
	// A generated host name is known only after registration. Preserve the
	// partial OSD descriptor if it conflicts, without moving any CRUSH bucket.
	if err := f.validateOSDPlacement(config); err != nil {
		return launch, fmt.Errorf("place registered osd.%d: %w", id, err)
	}
	if buckets != nil && !buckets[config.Host] {
		// Creating the bucket here leaves the booting OSD's create-or-move
		// only its own insertion; a missing zone or rack is created with the host.
		args := []string{"osd", "crush", "add-bucket", config.Host, "host", "root=" + config.Root}
		if config.Zone != "" {
			args = append(args, "zone="+config.Zone)
		}
		if config.Rack != "" {
			args = append(args, "rack="+config.Rack)
		}
		if _, err := f.conn.ceph(ctx, args...); err != nil {
			return launch, fmt.Errorf("create CRUSH host %s of osd.%d: %w", config.Host, id, err)
		}
		buckets[config.Host] = true
	}
	keyring := keyringEntry(fmt.Sprintf("osd.%d", id), string(secret))
	if err := f.stores.requireFresh(ctx, id); err != nil {
		return launch, err
	}
	if err := f.clearSocket(ctx, fmt.Sprintf("osd.%d", id)); err != nil {
		return launch, err
	}
	if f.prepareCapacity != nil {
		if err := f.prepareCapacity(ctx, id); err != nil {
			return launch, err
		}
	}
	launch.recipe = f.launchRecipe(osd, keyring)
	return launch, nil
}

// startOSD creates and starts the container of a registered OSD and records
// it in the OSD's handle, also when the start then fails. It does not use
// c.mu, so that Run can start several OSDs at once. The topology caller holds
// c.mu until every start joins; a launch admits only one creation attempt.
func (f osdFleet) startOSD(ctx context.Context, launch osdLaunch) error {
	if launch.osd == nil || launch.recipe == nil {
		return errors.New("OSD launch preparation is incomplete")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !launch.recipe.started.CompareAndSwap(false, true) {
		return fmt.Errorf("osd.%d creation was already attempted; do not replay its launch", launch.osd.ID)
	}
	if launch.osd.Container != nil {
		return fmt.Errorf("osd.%d already has a container; do not rebind its handle", launch.osd.ID)
	}
	ctr, err := f.stores.runOSD(ctx, launch.recipe.image, launch.recipe)
	if ctr != nil {
		launch.osd.Container = ctr
	}
	if err != nil {
		name := fmt.Sprintf("osd.%d", launch.osd.ID)
		_, err = withBootstrapRefusal(ctx, name, ctr, err)
		return withStartupContext(ctx, "", fmt.Errorf("run ceph %s: %w", name, err), startupTarget{name, ctr})
	}
	return nil
}

// assignDeviceClass applies the configured class of an OSD that is up.
func (om osdMap) assignDeviceClass(ctx context.Context, osd *OSDContainer) error {
	if osd.placement.DeviceClass == "" {
		return nil
	}
	// Ceph assigns a class from the sparse backing device during startup.
	// A different explicit class must be applied through the CRUSH CLI.
	for _, args := range [][]string{
		{"osd", "crush", "rm-device-class", fmt.Sprintf("osd.%d", osd.ID)},
		{"osd", "crush", "set-device-class", osd.placement.DeviceClass, fmt.Sprintf("osd.%d", osd.ID)},
	} {
		if _, err := om.conn.ceph(ctx, args...); err != nil {
			return fmt.Errorf("assign osd.%d device class: %w", osd.ID, err)
		}
	}
	return nil
}

// removeOSD implements OSDContainer.Remove, which documents the behavior. The caller
// checks the handle under the topology lock.
func (c *Container) removeOSD(ctx context.Context, handle *OSDContainer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.closed {
		return errClusterTerminated
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	id := handle.ID
	if err := c.fleet.osdHandles.current(handle); err != nil {
		return err
	}
	osd := handle
	if osd.releasing {
		return invalidRequest("osd.%d is being released; retry OSDContainer.Release", id)
	}
	if osd.detaching {
		return invalidRequest("osd.%d is being detached; retry OSDContainer.Detach", id)
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	name := fmt.Sprintf("osd.%d", id)
	if err := c.osdFleet().checkOSDRemovable(ctx, osd); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	osd.removing = true
	if osd.Container != nil {
		if err := c.native.fence(ctx, osd.GetContainerID()); err != nil {
			return fmt.Errorf("stop native commands for %s: %w", name, err)
		}
	}
	return c.osdFleet().retireOSD(ctx, osd)
}

// retireOSD drains and purges osd, whose removal the caller admitted and whose
// native commands it fenced, terminates its container, discards its storage,
// releases its device claim and forgets it. A failed step keeps the OSD
// owned for a retry. The caller holds c.mu.
func (f osdFleet) retireOSD(ctx context.Context, osd *OSDContainer) error {
	if err := f.drainAndPurgeOSD(ctx, osd); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if osd.Container != nil {
		if err := osd.Terminate(ctx); !onlyMissingHostResource(err) {
			return fmt.Errorf("terminate osd.%d: %w", osd.ID, classifyDispatched(ctx, err))
		}
	}
	if err := f.stores.discard(ctx, osd.ID); err != nil {
		return err
	}
	// The container is gone when it was terminated above; a launch that never
	// created one keeps no claim, and an unconfirmed lost create reply keeps it
	// for Terminate.
	f.deviceClaims.release(osd.ID, osd.Container != nil)
	f.osdHandles.forget(osd.ID)
	return nil
}

// checkOSDRemovable verifies, before removeOSD fences or changes anything,
// that osd is the registered native OSD this handle created and that another
// owned OSD retains its container and remains outside removal or detach. A purge
// whose response was lost is settled here by a fresh, strict absence. The caller holds c.mu.
func (f osdFleet) checkOSDRemovable(ctx context.Context, osd *OSDContainer) error {
	id := osd.ID
	if osd.purged {
		return nil
	}
	if !naming.ValidUUID(osd.nativeUUID, naming.AnyNonNilUUID) {
		return fmt.Errorf("osd.%d registration UUID is unavailable", id)
	}
	dump, err := osdMap{f.conn}.removalDump(ctx)
	if err != nil {
		return err
	}
	if _, exists := dump.osds[id]; !exists && osd.purgeIssued {
		// The previous purge may have committed despite a lost response.
		// A fresh, strict absence can settle only this handle's own request.
		osd.purged = true
		return nil
	}
	if _, err := f.osdHandles.ownedState(dump, id); err != nil {
		return err
	}
	for otherID, other := range f.osdHandles.each() {
		if otherID == id || !other.runningCapable() {
			continue
		}
		if _, err := f.osdHandles.ownedState(dump, otherID); err == nil {
			return nil
		}
	}
	return invalidRequest("cannot remove the last OSD; terminate the cluster instead")
}

// drainAndPurgeOSD takes osd out of the data placement, waits for the drain,
// stops its container, waits until the MONs report it down and purges it,
// rereading the owned native state between the steps. It marks purgeIssued
// before the purge request, whose lost response does not tell whether the MON
// committed it. An already purged OSD is left alone. The caller holds c.mu and
// has fenced the OSD's native commands.
func (f osdFleet) drainAndPurgeOSD(ctx context.Context, osd *OSDContainer) error {
	id := osd.ID
	name := fmt.Sprintf("osd.%d", id)
	if osd.purged {
		return nil
	}
	// Reweight avoids the small-cluster active+remapped case documented by Ceph.
	if _, err := f.removalOSDState(ctx, id); err != nil {
		return err
	}
	// An OSD registered by osd new may never have booted into CRUSH.
	if _, err := f.conn.ceph(ctx, "osd", "crush", "reweight", name, "0"); err != nil {
		var failure *NativeFailure
		if !errors.As(err, &failure) || failure.Errno != "ENOENT" {
			return err
		}
	}
	if err := f.removalOSDMutation(ctx, id, "osd", "out", strconv.Itoa(id)); err != nil {
		return err
	}
	if err := f.waitOSDRemoval(ctx, id, true); err != nil {
		return fmt.Errorf("drain %s: %w", name, err)
	}
	if _, err := f.removalOSDState(ctx, id); err != nil {
		return err
	}
	if osd.Container != nil {
		stopTimeout := 10 * time.Second
		if err := osd.Stop(ctx, &stopTimeout); !onlyMissingHostResource(err) {
			return fmt.Errorf("stop %s: %w", name, classifyDispatched(ctx, err))
		}
	}
	if err := f.waitOSDRemoval(ctx, id, false); err != nil {
		return fmt.Errorf("wait for %s down: %w", name, err)
	}
	if _, err := f.removalOSDState(ctx, id); err != nil {
		return err
	}
	// Mark before the request because cancellation/transport failure does
	// not establish whether the MON committed the purge.
	osd.purgeIssued = true
	if _, err := f.conn.ceph(ctx, "osd", "purge", strconv.Itoa(id), "--yes-i-really-mean-it"); err != nil {
		return err
	}
	osd.purged = true
	return nil
}

// Native reads and each mutation remain inside the serialized removal. A
// malformed/missing/replaced identity stops the operation immediately rather
// than being polled until timeout and then mistaken for successful draining.
func (om osdMap) removalDump(ctx context.Context) (osdPolicySnapshot, error) {
	if err := ctx.Err(); err != nil {
		return osdPolicySnapshot{}, err
	}
	dump, err := om.policyDump(ctx)
	if err != nil {
		return dump, err
	}
	return dump, ctx.Err()
}

// removalOSDState reads the native state of one OSD of an ongoing removal.
// The caller holds c.mu.
func (f osdFleet) removalOSDState(ctx context.Context, id int) (OSDState, error) {
	dump, err := osdMap{f.conn}.removalDump(ctx)
	if err != nil {
		return OSDState{}, err
	}
	return f.osdHandles.ownedState(dump, id)
}

// removalOSDMutation runs one mutation of a removal after re-checking the OSD.
// The caller holds c.mu.
func (f osdFleet) removalOSDMutation(ctx context.Context, id int, args ...string) error {
	if _, err := f.removalOSDState(ctx, id); err != nil {
		return err
	}
	_, err := f.conn.ceph(ctx, args...)
	return err
}

// waitOSDRemoval waits for the drain or the stop of an OSD in removal. When ctx
// ends the wait, the error keeps the last refusal of the drain, also when ctx
// ended during a later check. The caller holds c.mu.
func (f osdFleet) waitOSDRemoval(ctx context.Context, id int, drain bool) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var last error
	for {
		state, err := f.removalOSDState(ctx, id)
		if err != nil {
			return errors.Join(err, last)
		}
		if !drain && !state.Up {
			return nil
		}
		if drain {
			if _, err := f.conn.ceph(ctx, "osd", "safe-to-destroy", strconv.Itoa(id)); err == nil {
				return nil
			} else if waitEnded(ctx) {
				last = errors.Join(last, err)
			} else {
				last = err
			}
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-ticker.C:
		}
	}
}

// waitUpPending waits until every OSD of ids is up and in. A failed osd dump
// is retried; a dump that the policy decoder refuses ends the wait at once.
// With an error, which names them, it returns the OSDs of ids that the last
// dump did not show up and in: all of them when no dump was read.
func (om osdMap) waitUpPending(ctx context.Context, ids []int) ([]int, error) {
	pending := slices.Clone(ids)
	pollCtx, stop := context.WithCancel(ctx)
	defer stop()
	var malformed error
	err := clusterutil.Poll(pollCtx, func() (bool, error) {
		data, err := om.conn.ceph(pollCtx, "osd", "dump", "--format", "json")
		if err != nil {
			return false, err
		}
		dump, err := decodeOSDPolicyDump(data)
		if err != nil {
			malformed = err
			stop()
			return false, err
		}
		pending = pending[:0]
		for _, id := range ids {
			if state, ok := dump.osds[id]; !ok || !state.Up || !state.In {
				pending = append(pending, id)
			}
		}
		return len(pending) == 0, nil
	})
	if err == nil {
		return nil, nil
	}
	names := make([]string, len(pending))
	for i, id := range pending {
		names[i] = fmt.Sprintf("osd.%d", id)
	}
	if malformed != nil && ctx.Err() == nil {
		err = malformed
	}
	return pending, fmt.Errorf("wait for %s up/in: %w", strings.Join(names, ", "), err)
}

// osdStartupTargets are the startup targets of the OSDs of launches whose
// IDs are in pending.
func osdStartupTargets(launches []osdLaunch, pending []int) []startupTarget {
	var targets []startupTarget
	for _, launch := range launches {
		if slices.Contains(pending, launch.osd.ID) {
			targets = append(targets, startupTarget{fmt.Sprintf("osd.%d", launch.osd.ID), launch.osd.Container})
		}
	}
	return targets
}

// startOSDs starts the containers of launches, at most initialOSDStarts at
// once and in their order. After the first failure, or once ctx ends, it
// starts no further OSD but waits for those already starting. The error of
// the first failure comes first, joined with those of the others.
func (f osdFleet) startOSDs(ctx context.Context, launches []osdLaunch) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	failed := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(errs) != 0
	}
	slots := make(chan struct{}, min(len(launches), initialOSDStarts))
	var skipped *osdLaunch
	for i, launch := range launches {
		acquired := false
		select {
		case slots <- struct{}{}:
			acquired = true
		case <-ctx.Done():
		}
		if !acquired {
			skipped = &launches[i]
			break
		}
		// A slot and the end of ctx can be ready together.
		if ctx.Err() != nil || failed() {
			<-slots
			skipped = &launches[i]
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			if err := f.startOSD(ctx, launch); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(errs) == 0 && skipped != nil {
		return fmt.Errorf("start ceph osd.%d: %w", skipped.osd.ID, context.Cause(ctx))
	}
	return errors.Join(errs...)
}

// With the fixture annex, native mClock calibration exhausted a 426 MiB
// file and completed at 427 MiB. The probe used whole MiB. It does not
// predict capacity under caller tuning or a different OSD binary.
func (o options) checkOSDFileCapacity(image, version string) error {
	if version != "17.2.8" || image != o.essentialImage || o.objectStore() != OSDBlueStore || o.osdStorageSet&osdStorageBlockSize == 0 || o.osdBenchmark != OSDBenchmarkNative || o.blockSize > 426<<20 {
		return nil
	}
	// The numeric ID is assigned only after admission. An instance-specific
	// override can therefore put the OSD outside the measured configuration.
	for _, section := range o.userConfig {
		if section.name == "global" || section.name == "osd" || strings.HasPrefix(section.name, "osd.") {
			for _, entry := range section.entries {
				if entry.key == "bluestore_rocksdb_options" || entry.key == "bluestore_rocksdb_options_annex" {
					return nil
				}
			}
		}
	}
	return &OperationError{Kind: ErrUnsupported, Op: "prepare OSD", Target: "BlueStore block file", Version: version, Capability: fmt.Sprintf("native mClock startup benchmark on %d bytes (426 MiB failed, 427 MiB started)", o.blockSize)}
}
