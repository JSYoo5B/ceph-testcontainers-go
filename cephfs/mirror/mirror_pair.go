package mirror

import (
	"context"
	"encoding/json"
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
