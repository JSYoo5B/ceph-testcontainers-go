package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// cephFSMirrorPair is the identity of a mirror's two filesystems that Run
// records: the clusters, the filesystem names and IDs, the source metadata
// pool and both metadata pool IDs, the client entities and the destination
// site. The IDs and pools are read from the clusters once, and
// identityConfirmed says they were. It is comparable, so a receipt keeps a
// copy and finds any later change with ==. Every native selector reads it,
// never the exported descriptors of Container.
type cephFSMirrorPair struct {
	source, destination                             *ceph.Container
	sourceFilesystem, destinationFilesystem         string
	sourceFilesystemID, destinationFilesystemID     int
	metadataPool                                    string
	sourceMetadataPoolID, destinationMetadataPoolID int64
	identityConfirmed                               bool
	sourceClient, destinationClient                 string
	destinationSite                                 string
}

func (mirror *Container) loadFilesystemIdentity(ctx context.Context) error {
	mirror.pair.identityConfirmed = false
	source, err := readFilesystemIdentity(ctx, mirror.pair.source, mirror.pair.sourceFilesystem, "inspect mirrored filesystem identity")
	if err != nil {
		return fmt.Errorf("inspect mirrored source filesystem identity: %w", err)
	}
	data, err := mirror.pair.source.Ceph(ctx, "osd", "pool", "ls", "detail", "--format", "json")
	if err != nil {
		return fmt.Errorf("inspect mirrored filesystem metadata pool: %w", err)
	}
	var pools []struct {
		ID   *int64 `json:"pool_id"`
		Name string `json:"pool_name"`
	}
	if err := json.Unmarshal(data, &pools); err != nil {
		return fmt.Errorf("decode mirrored filesystem metadata pools: %w", err)
	}
	poolName := ""
	for _, pool := range pools {
		if pool.ID != nil && *pool.ID == source.metadataPool && pool.Name != "" {
			poolName = pool.Name
			break
		}
	}
	if poolName == "" {
		return fmt.Errorf("mirrored filesystem metadata pool ID %d was not found in native pool listing", source.metadataPool)
	}
	mirror.pair.sourceFilesystemID, mirror.pair.metadataPool, mirror.pair.sourceMetadataPoolID = source.id, poolName, source.metadataPool
	destination, err := readFilesystemIdentity(ctx, mirror.pair.destination, mirror.pair.destinationFilesystem, "inspect destination mirrored filesystem identity")
	if err != nil {
		return fmt.Errorf("inspect mirrored destination filesystem identity: %w", err)
	}
	mirror.pair.destinationFilesystemID, mirror.pair.destinationMetadataPoolID = destination.id, destination.metadataPool
	mirror.pair.identityConfirmed = true
	return nil
}

// confirmed reports whether Run read the identity of both filesystems. It is
// the only test of a complete pair: every operation that selects a native
// filesystem, pool or session through the pair requires it first.
func (p cephFSMirrorPair) confirmed() bool {
	return p.identityConfirmed && p.source != nil && p.destination != nil &&
		p.sourceFilesystem != "" && p.destinationFilesystem != "" &&
		p.sourceFilesystemID > 0 && p.destinationFilesystemID > 0 &&
		p.metadataPool != "" && p.sourceMetadataPoolID >= 0 && p.destinationMetadataPoolID >= 0 &&
		p.sourceClient != ""
}

// checkFilesystems reads the source and then the destination filesystem,
// requires the recorded filesystem ID and metadata pool ID of each and returns
// what it read. A failed read is a transient query error named by readOperation
// and wraps the cause. A report that does not decode is a permanent guard error
// with the mismatch text and the cause, and another identity is
// ceph.ErrInvalidRequest too. A failure at the source stops before the
// destination is read. The pair is confirmed.
func (p cephFSMirrorPair) checkFilesystems(ctx context.Context, readOperation, mismatch string) (source, destination cephFSFilesystemIdentity, err error) {
	for _, site := range []struct {
		cluster *ceph.Container
		name    string
		id      int
		poolID  int64
		read    *cephFSFilesystemIdentity
	}{
		{p.source, p.sourceFilesystem, p.sourceFilesystemID, p.sourceMetadataPoolID, &source},
		{p.destination, p.destinationFilesystem, p.destinationFilesystemID, p.destinationMetadataPoolID, &destination},
	} {
		identity, err := readFilesystemIdentity(ctx, site.cluster, site.name, readOperation)
		if errors.Is(err, errCephFSObservationGuard) {
			return source, destination, &cephFSObservationError{message: mismatch + ": " + err.Error(), cause: err, permanent: true}
		}
		if err != nil {
			return source, destination, err
		}
		if identity.id != site.id || identity.metadataPool != site.poolID {
			return source, destination, cephFSRefusal(mismatch)
		}
		*site.read = identity
	}
	return source, destination, nil
}

// requirePair refuses a fixture whose pair is not confirmed, which a failed
// Run leaves. Container.mu is held.
func (mirror *Container) requirePair() error {
	if !mirror.pair.confirmed() {
		return cephFSRefusal("CephFS mirror original filesystem identities are unavailable")
	}
	return nil
}

// requirePairAndPeer also requires one settled peer that the fixture owns.
// Container.mu is held.
func (mirror *Container) requirePairAndPeer() error {
	if err := mirror.requirePair(); err != nil {
		return err
	}
	if mirror.peer.id == "" || mirror.peer.pendingImport != nil {
		return cephFSRefusal("CephFS mirror owned peer identity is unavailable")
	}
	return nil
}
