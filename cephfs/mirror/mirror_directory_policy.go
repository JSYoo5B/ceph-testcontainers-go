package mirror

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
)

func (o *cephFSDirectoryOwnership) known(extra ...string) []string {
	paths := make(map[string]bool)
	maps.Copy(paths, o.owned)
	maps.Copy(paths, o.pendingRelease)
	maps.Copy(paths, o.rebalanceRelease)
	for _, p := range extra {
		paths[p] = true
	}
	return slices.Sorted(maps.Keys(paths))
}

func readDirectoryPolicy(ctx context.Context, pair cephFSMirrorPair, operation string, known []string) (map[string]bool, error) {
	listed, err := mgrcommand.Listed(ctx, pair.source, directoryListCommand...)
	if err != nil {
		return nil, cephFSObserveQuery(operation, err)
	}
	if listed {
		data, err := pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "ls", pair.sourceFilesystem)
		if err != nil {
			return nil, cephFSObserveQuery(operation, err)
		}
		return decodeCephFSDirectoryPolicy(data)
	}
	client, err := pair.source.ClientContainer(ctx)
	if err != nil {
		return nil, cephFSObserveQuery(operation, err)
	}
	data, err := multicluster.Exec(ctx, client, "rados", "--pool", pair.metadataPool, "listomapkeys", "cephfs_mirror")
	if err != nil {
		return nil, cephFSObserveQuery(operation, err)
	}
	seen, err := decodeDirectoryKeys(data)
	if err != nil {
		return nil, err
	}
	// The MGR drops the key after the daemon acknowledges release, but
	// forgets the path later. Confirm missing registrations in memory last.
	for _, directory := range known {
		if seen[directory] {
			continue
		}
		_, err := readDirectoryMapping(ctx, pair, directory)
		if err == nil {
			seen[directory] = true
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return seen, nil
}

func decodeDirectoryKeys(data []byte) (map[string]bool, error) {
	var paths []string
	for line := range strings.Lines(string(data)) {
		key := strings.TrimSuffix(line, "\n")
		if strings.HasPrefix(key, "instance_") && len(key) > len("instance_") {
			continue
		}
		// Umbrella stores per-peer sync statistics alongside directory policy.
		if suffix, ok := strings.CutPrefix(key, "sync_stat/"); ok && suffix != "" {
			continue
		}
		directory, ok := strings.CutPrefix(key, "dir_map_")
		if !ok {
			return nil, cephFSObserveGuard("unexpected CephFS mirror index key")
		}
		paths = append(paths, directory)
	}
	return directoryPolicySet(paths)
}
