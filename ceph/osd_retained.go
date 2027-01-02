package ceph

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
)

// DetachedOSD is the retained store and MON registration of an OSD whose
// container OSDContainer.Detach removed. DetachedOSD.Reopen of the same cluster starts a new
// container on it once. The cluster owns the store: Terminate discards it
// with the owned volume, and the MONs keep the registration down meanwhile.
type DetachedOSD struct {
	detachedOSDLabel
	cluster     *Container
	id          int
	osdUUID     string
	fsid        string
	placement   OSDConfig
	image       string
	store       osdStoreIdentity
	reopened    bool
	offlineTool *OSDOfflineTool
	checkpoint  *OSDCheckpoint
	// staleCleanups holds socket cleanups whose end was unconfirmed. A
	// reopen settles them before it cleans again or creates a container, so
	// that a late removal cannot unlink the successor's socket. Guarded by
	// the cluster's topology lock.
	staleCleanups []rotationRun
}

// Promote Format to both values and pointers without copying the handle.
type detachedOSDLabel struct{}

// Format prints only the handle type to keep keyrings out of logs.
func (detachedOSDLabel) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "DetachedOSD") }

// ID returns the retained numeric OSD ID.
//
//purpose:observation
func (d *DetachedOSD) ID() int { return d.id }

// UUID returns the retained OSD UUID that the store and its MON registration hold.
//
//purpose:observation
func (d *DetachedOSD) UUID() string { return d.osdUUID }

// ClusterFSID returns the cluster FSID that the retained store holds.
//
//purpose:observation
func (d *DetachedOSD) ClusterFSID() string { return d.fsid }

// Placement returns the CRUSH location that DetachedOSD.Reopen starts the OSD in.
//
//purpose:observation
func (d *DetachedOSD) Placement() OSDConfig { return d.placement }

// osdStoreIdentity is what a detached store holds: its identity files and the
// inode and size of its block file, read through the volume helper.
type osdStoreIdentity struct {
	whoami, osdUUID, clusterFSID, keyring, block string
}

// changedFiles names the files of the store whose identity differs in other.
func (s osdStoreIdentity) changedFiles(other osdStoreIdentity) string {
	var names []string
	for _, file := range []struct{ name, was, is string }{
		{"whoami", s.whoami, other.whoami}, {"fsid", s.osdUUID, other.osdUUID}, {"ceph_fsid", s.clusterFSID, other.clusterFSID},
		{"keyring", s.keyring, other.keyring}, {"block", s.block, other.block},
	} {
		if file.was != file.is {
			names = append(names, file.name)
		}
	}
	return strings.Join(names, ", ")
}

// osdRetainedStoreScript checks and reads one store directory in one command,
// so that all its values come from one short read.
//
//go:embed internal/scripts/osd_retained_store.py
var osdRetainedStoreScript string

// retainedStore reads the identity of osd.id's directory without writing it.
// Every file must be a regular file, not a symbolic link.
func (s *osdVolumeStorage) retainedStore(ctx context.Context, id int) (osdStoreIdentity, error) {
	if id < 0 {
		return osdStoreIdentity{}, errors.New("OSD volume directory ID must be nonnegative")
	}
	if err := s.check(ctx); err != nil {
		return osdStoreIdentity{}, err
	}
	out, err := command(ctx, s.helper, "python3", "-I", "-c", osdRetainedStoreScript, osdVolumeDirectories.path(id))
	if err != nil {
		return osdStoreIdentity{}, fmt.Errorf("read retained osd.%d: %w", id, err)
	}
	// The script sends the files in base64, which []byte decodes, because a
	// JSON string cannot carry bytes that are not UTF-8.
	var store struct {
		Whoami      []byte `json:"whoami"`
		OSDUUID     []byte `json:"fsid"`
		ClusterFSID []byte `json:"ceph_fsid"`
		Keyring     []byte `json:"keyring"`
		Block       string `json:"block"`
	}
	if err := json.Unmarshal(out, &store); err != nil {
		return osdStoreIdentity{}, fmt.Errorf("decode retained osd.%d: %w", id, err)
	}
	return osdStoreIdentity{whoami: string(store.Whoami), osdUUID: string(store.OSDUUID), clusterFSID: string(store.ClusterFSID),
		keyring: string(store.Keyring), block: store.Block}, nil
}

// matches reports why a store does not hold osd.id of osdUUID in the cluster
// fsid, or nil. Its keyring must name osd.id with a key.
func (s osdStoreIdentity) matches(id int, osdUUID, fsid string) error {
	switch {
	case strings.TrimSpace(s.whoami) != strconv.Itoa(id):
		return invalidRequest("retained store holds osd.%s, not osd.%d", strings.TrimSpace(s.whoami), id)
	case strings.TrimSpace(s.osdUUID) != osdUUID:
		return invalidRequest("retained osd.%d store holds another OSD UUID", id)
	case strings.TrimSpace(s.clusterFSID) != fsid:
		return invalidRequest("retained osd.%d store belongs to another cluster FSID", id)
	}
	if _, err := osdKeyringSecret(s.keyring, id); err != nil {
		return err
	}
	if s.block == "" {
		return fmt.Errorf("retained osd.%d block identity is unavailable", id)
	}
	return nil
}

// osdKeyringSecret returns the key of the [osd.id] section of keyring.
func osdKeyringSecret(keyring string, id int) (string, error) {
	keys := clusterutil.KeyringKeys([]byte(keyring), fmt.Sprintf("osd.%d", id))
	switch {
	case len(keys) > 1:
		return "", fmt.Errorf("retained osd.%d keyring has more than one key", id)
	case len(keys) == 0 || keys[0].Value == "":
		return "", fmt.Errorf("retained osd.%d keyring has no key for osd.%d", id, id)
	}
	return keys[0].Value, nil
}

// fsid reads the FSID that the MONs serve.
func (om osdMap) fsid(ctx context.Context) (string, error) {
	data, err := om.conn.ceph(ctx, "fsid")
	if err != nil {
		return "", fmt.Errorf("read cluster FSID: %w", err)
	}
	fsid, ok := naming.ParseUUID(strings.TrimSpace(string(data)), naming.AnyNonNilUUID)
	if !ok {
		return "", fmt.Errorf("cluster FSID %q is not a UUID", strings.TrimSpace(string(data)))
	}
	return fsid.String(), nil
}

// detachOSD implements OSDContainer.Detach, which documents the behavior. The caller
// checks the handle under the topology lock.
func (c *Container) detachOSD(ctx context.Context, handle *OSDContainer) (*DetachedOSD, error) {
	id := handle.ID
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if !c.settings.osdVolumeStorage || !c.fleet.stores.hasVolume() {
		return nil, invalidRequest("OSDContainer.Detach retains stores only with OSDStorage.WithVolume")
	}
	if err := c.fleet.osdHandles.current(handle); err != nil {
		return nil, err
	}
	osd := handle
	if osd.removing || osd.purged || osd.purgeIssued {
		return nil, invalidRequest("osd.%d is being removed; retry OSDContainer.Remove", id)
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	name := fmt.Sprintf("osd.%d", id)
	fsid, err := osdMap{c.conn()}.fsid(ctx)
	if err != nil {
		return nil, err
	}
	if !osd.detachRemoved {
		if _, err := c.osdFleet().removalOSDState(ctx, id); err != nil {
			return nil, err
		}
		if osd.Container == nil {
			return nil, invalid(fmt.Errorf("%s has no container to detach", name))
		}
		containerID := osd.GetContainerID()
		if err := c.faults.refuseInstanceFaults(ctx, id, containerID); err != nil {
			return nil, err
		}
		osd.detaching = true
		if err := c.native.fence(ctx, containerID); err != nil {
			return nil, fmt.Errorf("stop native commands for %s: %w", name, err)
		}
		stopTimeout := 10 * time.Second
		if err := osd.Stop(ctx, &stopTimeout); !onlyMissingHostResource(err) {
			return nil, fmt.Errorf("stop %s: %w", name, classifyDispatched(ctx, err))
		}
		if err := c.osdFleet().waitOSDRemoval(ctx, id, false); err != nil {
			return nil, fmt.Errorf("wait for %s down: %w", name, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// A stopped container could still be started through a raw handle;
		// the store is released only after the container is gone.
		if err := osd.Terminate(ctx); !onlyMissingHostResource(err) {
			return nil, fmt.Errorf("remove %s container: %w", name, classifyDispatched(ctx, err))
		}
		osd.detachRemoved = true
	}
	return c.osdFleet().parkDetached(ctx, osd, fsid)
}

// parkDetached checks that osd, whose container detachOSD removed, is still
// the owned native OSD and that its retained store records its identity in
// the cluster fsid, and then parks it as a detached OSD that Reopen can start
// again. The caller holds c.mu.
func (f osdFleet) parkDetached(ctx context.Context, osd *OSDContainer, fsid string) (*DetachedOSD, error) {
	id := osd.ID
	if _, err := f.removalOSDState(ctx, id); err != nil {
		return nil, err
	}
	store, err := f.stores.retainedStore(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := store.matches(id, osd.nativeUUID, fsid); err != nil {
		return nil, err
	}
	detached := &DetachedOSD{cluster: f.owner, id: id, osdUUID: osd.nativeUUID, fsid: fsid, placement: osd.placement, image: osd.image, store: store}
	f.osdHandles.park(id, detached)
	return detached, nil
}

// reopenOSD implements DetachedOSD.Reopen, which documents the behavior. The caller
// checks the handle under the topology lock.
func (c *Container) reopenOSD(ctx context.Context, detached *DetachedOSD, plan osdPlan) (*OSDContainer, error) {
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if detached.cluster != c {
		return nil, invalidRequest("the detached OSD belongs to another cluster")
	}
	if err := c.osdFleet().checkReopenable(detached); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.osdFleet().reopenPreflight(ctx, detached); err != nil {
		return nil, err
	}
	// The stale socket cleanup is idempotent and runs before the handle is
	// consumed, so that its failure is a known zero-dispatch refusal that
	// leaves the detached OSD reusable. The topology lock is held throughout.
	if err := c.osdFleet().clearStaleOSDSocket(ctx, detached); err != nil {
		return nil, err
	}
	// Last check before the irreversible transition.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	image := detached.image
	if plan.imageSet {
		image = plan.image
	}
	return c.osdFleet().reopenDetached(ctx, detached, image)
}

// checkReopenable refuses a detached OSD that is not the one parked under its
// ID, whose ID another handle owns, or whose cluster has no volume storage
// left. The caller holds c.mu.
func (f osdFleet) checkReopenable(detached *DetachedOSD) error {
	if err := f.checkOfflineHandle(detached); err != nil {
		return err
	}
	return detached.checkCheckpointReopen()
}

// checkOfflineHandle admits the one parked generation only while it has no
// tool attachment. The caller holds Container.mu.
func (f osdFleet) checkOfflineHandle(detached *DetachedOSD) error {
	id := detached.id
	if detached.reopened || f.osdHandles.detachedOf(id) != detached {
		return invalid(fmt.Errorf("osd.%d was already reopened", id))
	}
	if f.osdHandles.get(id) != nil {
		return invalid(fmt.Errorf("osd.%d is owned by another handle", id))
	}
	if !f.stores.hasVolume() {
		return invalidRequest("OSD volume storage is unavailable")
	}
	if detached.offlineTool != nil {
		return invalidRequest("osd.%d has an offline tool attachment; close it before continuing", id)
	}
	return nil
}

// reopenDetached consumes detached, which passed checkReopenable and the
// reopen preflight, and owns a new handle under its ID: it starts the OSD from
// image on its retained store, waits until it is up and checks that the
// native OSD still has its identity. The new handle stays owned when a step
// fails. The caller holds c.mu.
func (f osdFleet) reopenDetached(ctx context.Context, detached *DetachedOSD, image string) (*OSDContainer, error) {
	id := detached.id
	detached.reopened = true
	osd := &OSDContainer{ID: id, owner: f.owner, nativeUUID: detached.osdUUID, placement: detached.placement, image: image}
	f.osdHandles.unpark(id, osd)
	launch := osdLaunch{osd: osd, recipe: f.launchRecipe(osd, []byte(detached.store.keyring))}
	return osd, f.bringUpOSD(ctx, launch, func(ctx context.Context) error {
		_, err := f.removalOSDState(ctx, id)
		return err
	})
}

// clearStaleOSDSocket removes the socket that the removed daemon left in the
// shared run directory, like clearAdminSocket, but under the supervisor. An
// earlier cleanup of this detached OSD whose end was unconfirmed is first
// stopped or confirmed finished; while that fails, no new cleanup or reopen
// can start. A cleanup whose own end stays unconfirmed is recorded in the
// same way and returned as an error. Only an error without such a record
// proves that no cleanup command can still run, and only then may the caller
// retry. The caller holds c.mu.
func (f osdFleet) clearStaleOSDSocket(ctx context.Context, detached *DetachedOSD) error {
	if !f.runDir.published() {
		return nil
	}
	daemon := fmt.Sprintf("osd.%d", detached.id)
	for len(detached.staleCleanups) > 0 {
		run := detached.staleCleanups[0]
		err := supervised.Cancel(ctx, run.ctr, "stale admin socket cleanup", run.marker)
		if err != nil {
			if _, stateErr := run.ctr.State(ctx); !errdefs.IsNotFound(stateErr) {
				return fmt.Errorf("an earlier cleanup of the admin socket of %s may still run and cannot be stopped yet: %w", daemon, err)
			}
		}
		detached.staleCleanups = detached.staleCleanups[1:]
	}
	control := f.conn.cliContainer()
	if control == nil {
		return errControlUnavailable
	}
	result, err := supervised.Command(ctx, control, "stale admin socket cleanup", f.settings.startupTimeout, adminSocketStdoutLimit, adminSocketStderrLimit,
		"rm", "-f", adminSocketPath(daemon))
	if err != nil {
		if marker, unconfirmed := supervised.Unconfirmed(err); unconfirmed {
			detached.staleCleanups = append(detached.staleCleanups, rotationRun{ctr: control, marker: marker})
		}
		return fmt.Errorf("clear admin socket of %s: %w", daemon, err)
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("clear admin socket of %s: %w", daemon, nativeFailure("rm", result.ExitCode, nil, result.Stderr))
	}
	return nil
}

// reopenPreflight reads, without writing, everything that a reopen relies on:
// the store, which must be the detached one, and its registration.
// The caller holds Container.mu.
func (f osdFleet) reopenPreflight(ctx context.Context, detached *DetachedOSD) error {
	id := detached.id
	store, err := f.stores.retainedStore(ctx, id)
	if err != nil {
		return err
	}
	if store != detached.store {
		return invalid(fmt.Errorf("retained osd.%d store changed since it was detached: %s", id, detached.store.changedFiles(store)))
	}
	return f.checkRetainedRegistration(ctx, detached, store)
}

// checkRetainedRegistration checks that store, which the caller just read,
// holds the detached OSD and that the MONs still register it, down and with
// the key of store. It does not read the store. The caller holds Container.mu.
func (f osdFleet) checkRetainedRegistration(ctx context.Context, detached *DetachedOSD, store osdStoreIdentity) error {
	id := detached.id
	fsid, err := osdMap{f.conn}.fsid(ctx)
	if err != nil {
		return err
	}
	if err := store.matches(id, detached.osdUUID, fsid); err != nil {
		return err
	}
	dump, err := osdMap{f.conn}.removalDump(ctx)
	if err != nil {
		return err
	}
	state, exists := dump.osds[id]
	if !exists {
		return invalid(fmt.Errorf("retained osd.%d is no longer registered", id))
	}
	if actual, ok := naming.ParseUUID(state.UUID, naming.UUIDRule{AnySpelling: true, AdmitNil: true}); !ok || detached.osdUUID != actual.String() {
		return invalid(fmt.Errorf("native osd.%d UUID no longer matches its retained registration", id))
	}
	if state.Up {
		return invalid(fmt.Errorf("retained osd.%d is up; another instance uses its registration", id))
	}
	key, err := f.conn.ceph(ctx, "auth", "get-key", fmt.Sprintf("osd.%d", id))
	if err != nil {
		return fmt.Errorf("read the MON key of osd.%d: %w", id, err)
	}
	stored, err := osdKeyringSecret(store.keyring, id)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(key)) != stored {
		return invalid(fmt.Errorf("the MON key of osd.%d differs from its retained keyring", id))
	}
	return nil
}
