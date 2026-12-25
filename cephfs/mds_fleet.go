package cephfs

import (
	"context"
	"errors"
	"fmt"
	iofs "io/fs"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// mdsFleet runs the MDS lifecycle of one filesystem: the daemon starts with
// their admission, publication and credentials, scaling with its phases, MDS
// status and readiness, the cold start of a filesystem created without an
// initial MDS, the replacement of a stopped daemon, the removal of a stopped
// daemon and the teardown of every daemon when the filesystem is removed.
//
// It owns the filesystem's MDS state (mds: the roster and the cold-start
// record) and the first-MDS slot (first: the Filesystem's embedded container,
// which the cold start, retirement, stopped removal and teardown re-seat). It
// acts for the filesystem through its foundation core (core) and its setup
// configuration (config, whose MDS counts scaling rewrites) and reads the descriptor
// fields a caller may edit (descriptor) only to refuse an edited descriptor. It
// holds no pointer to the Filesystem itself: Filesystem.fleet is its only
// constructor, binding each of these once, and an MDS creation record keeps a
// copy of the fleet that created it.
//
// The fleet adds no lock. Its operations take setupMu and the cluster mutex
// themselves, in the package order (setupMu first), at the same points as when
// they were Filesystem methods; the roster's two-key contract, written on
// mdsRoster, still decides which of them may read or write the MDS state.
type mdsFleet struct {
	core       *fsbase.Core
	config     *Config
	mds        *mdsState
	first      *testcontainers.Container
	descriptor filesystemDescriptor
}

// filesystemDescriptor points at the exported descriptor fields of a
// Filesystem. Callers may edit them; the MDS ownership proofs refuse a
// descriptor that no longer matches the identity.
type filesystemDescriptor struct {
	name, metadataPool, dataPool *string
}

// fleet returns the MDS fleet of fs. fs is not nil.
func (fs *Filesystem) fleet() mdsFleet {
	return mdsFleet{
		core: fsbase.Of(fs), config: &fs.config, mds: &fs.mds, first: &fs.Container,
		descriptor: filesystemDescriptor{name: &fs.FilesystemName, metadataPool: &fs.MetadataPool, dataPool: &fs.DataPool},
	}
}

// removeAll terminates every owned daemon of a filesystem being removed,
// deletes its service registration and every retained key, drops it from the
// roster and clears the first-MDS slot. Owner held: removeFilesystem holds
// setupMu and the cluster mutex and has already removed the native filesystem.
func (f mdsFleet) removeAll(ctx context.Context) error {
	c, name := f.core.Cluster(), f.core.Name()
	for _, daemon := range f.mds.roster.snapshot() {
		if daemon.Container != nil {
			if err := f.terminateMDSContainer(ctx, daemon.Container); err != nil {
				return fmt.Errorf("terminate mds.%s of removed cephfs %q: %w", daemon.ID, name, err)
			}
		}
		f.unpublishMDS(daemon)
	}
	*f.first = nil
	ids := make([]string, 0, len(f.mds.credentials))
	for id := range f.mds.credentials {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if err := deleteMDSKey(ctx, c, id); err != nil {
			return fmt.Errorf("remove key of mds.%s: %w", id, err)
		}
		delete(f.mds.credentials, id)
	}
	return nil
}

// terminateMDSContainer cancels commands before destroying their executor.
// A stopped container may only allow confirmation once it is gone. Owner held.
func (f mdsFleet) terminateMDSContainer(ctx context.Context, ctr testcontainers.Container) error {
	c, id := f.core.Cluster(), ctr.GetContainerID()
	early := servicehook.FenceNative(ctx, c, id)
	if err := ctr.Terminate(ctx); err != nil && !servicehook.OnlyMissingHostResource(err) {
		return errors.Join(err, early)
	}
	return servicehook.FenceNative(ctx, c, id)
}

// unpublishMDS is the inverse of publishStartedMDS: it deletes the service
// registration of daemon while it still names daemon's container, drops
// daemon from the roster and, when the first-MDS slot held daemon's
// container, re-seats it on the first remaining member, or clears it. Owner
// held: the caller holds the cluster mutex.
func (f mdsFleet) unpublishMDS(daemon *MDS) {
	c := f.core.Cluster()
	if daemon.Container != nil {
		service := "mds." + daemon.ID
		if owned := servicehook.Service(c, service); owned != nil && owned.GetContainerID() == daemon.GetContainerID() {
			servicehook.DeleteService(c, service)
		}
	}
	f.mds.roster.remove(daemon)
	if daemon.Container != nil && *f.first != nil && (*f.first).GetContainerID() == daemon.GetContainerID() {
		*f.first = nil
		if f.mds.roster.count() > 0 {
			*f.first = f.mds.roster.at(0).Container
		}
	}
}

// deleteMDSKey deletes the auth entity of the daemon id. A key that does not
// exist is already deleted.
func deleteMDSKey(ctx context.Context, c *ceph.Container, id string) error {
	if _, err := c.Ceph(ctx, "auth", "del", "mds."+id); err != nil && !errors.Is(err, iofs.ErrNotExist) && !strings.Contains(err.Error(), "does not exist") {
		return err
	}
	return nil
}

// ownedNames returns the IDs of the owned daemons in creation order. Owner
// held: removeFilesystem calls it with the cluster mutex held.
func (f mdsFleet) ownedNames() []string {
	var names []string
	for _, mds := range f.mds.roster.members() {
		if mds != nil {
			names = append(names, mds.ID)
		}
	}
	return names
}

// addConfigTargets adds the containers of the owned daemons that read the
// cluster's ceph.conf to targets. Owner held: ceph.Container calls
// ConfigTargets with its mutex held.
func (f mdsFleet) addConfigTargets(targets map[string]testcontainers.Container) {
	for _, mds := range f.mds.roster.members() {
		if mds != nil && mds.Container != nil {
			targets["mds."+mds.ID] = mds.Container
		}
	}
}

// adminTarget resolves a registered original handle under the topology lock.
func (f mdsFleet) adminTarget(name string) testcontainers.Container {
	for _, d := range f.mds.roster.members() {
		if d != nil && d.identity != nil && !d.identity.removed && name == "mds."+d.identity.name && f.checkOwnedMDS(d, d.identity) == nil {
			return d.identity.container
		}
	}
	return nil
}
