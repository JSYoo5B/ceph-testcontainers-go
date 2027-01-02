package mirror

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
)

func (mirror *Container) waitForDaemonRegistrations(ctx context.Context, count int) error {
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var lastErr error
	for {
		serviceData, err := mirror.pair.source.Ceph(waitCtx, "service", "dump", "--format", "json")
		var ownedIDs map[string]bool
		if err == nil {
			ownedIDs, err = cephFSMirrorOwnedInstanceIDs(serviceData, mirror.roster.sourceID)
			if err == nil && len(ownedIDs) != count {
				err = fmt.Errorf("owned native registered daemons=%d want=%d", len(ownedIDs), count)
			}
		}
		var data []byte
		if err == nil {
			data, err = mirror.pair.source.Ceph(waitCtx, "fs", "snapshot", "mirror", "daemon", "status")
		}
		if err == nil {
			var registered int
			registered, err = countCephFSMirrorRegistrations(data, mirror.pair.sourceFilesystem, mirror.peer.id, ownedIDs)
			if err == nil && registered == count {
				// Service reporting and directory policy discovery are independent
				// async paths. Verify every owned GID reached the policy before
				// adding any initial directory (zero assignments are expected).
				var watcherIDs map[string]bool
				watcherIDs, err = mirror.ownedFilesystemWatcherIDs(waitCtx)
				var distribution []byte
				if err == nil {
					distribution, err = mirror.pair.source.Ceph(waitCtx, "fs", "snapshot", "mirror", "show", "distribution", mirror.pair.sourceFilesystem)
				}
				if err == nil {
					err = cephFSMirrorPolicyKnowsInstances(distribution, watcherIDs)
				}
				if err == nil {
					return nil
				}
			}
			if err == nil {
				err = fmt.Errorf("native registered daemons=%d want=%d", registered, count)
			}
		}
		lastErr = multicluster.RetainWaitQueryCause(waitCtx, lastErr, err)
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("wait for initial CephFS mirror daemon registrations (last observation: %w): %w", multicluster.EndedCause{Ended: waitCtx.Err(), Err: lastErr}, waitCtx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func cephFSMirrorOwnedInstanceIDs(data []byte, sourceID string) (map[string]bool, error) {
	var serviceMap struct {
		Services map[string]struct {
			Daemons map[string]json.RawMessage `json:"daemons"`
		} `json:"services"`
	}
	if err := json.Unmarshal(data, &serviceMap); err != nil {
		return nil, fmt.Errorf("decode native CephFS mirror service map: %w", err)
	}
	ids := make(map[string]bool)
	for id, raw := range serviceMap.Services["cephfs-mirror"].Daemons {
		gid, err := strconv.ParseUint(id, 10, 64)
		if err != nil || gid == 0 {
			continue
		}
		var daemon struct {
			Metadata map[string]string `json:"metadata"`
		}
		if err := json.Unmarshal(raw, &daemon); err != nil {
			return nil, fmt.Errorf("decode native CephFS mirror service %s: %w", id, err)
		}
		if daemon.Metadata["id"] == sourceID {
			ids[id] = true
		}
	}
	return ids, nil
}

// ServiceDaemon's RADOS session and FSMirror's filesystem RADOS session have
// different GIDs. Resolve each owned process through its exact admin-socket
// rados_inst address and the native mirror index object's watcher list.
func (mirror *Container) ownedFilesystemWatcherIDs(ctx context.Context) (map[string]bool, error) {
	watchers, err := readWatchers(ctx, mirror.pair, "list mirrored filesystem watchers")
	if err != nil {
		return nil, err
	}
	ids := make(map[string]bool)
	for _, daemon := range mirror.roster.daemons {
		session, err := readDaemonSession(ctx, daemon, mirror.pair, "inspect filesystem session for mirror daemon "+daemon.DaemonName)
		if err != nil {
			return nil, err
		}
		if session.failed {
			return nil, fmt.Errorf("mirror daemon %s filesystem session is unavailable", daemon.DaemonName)
		}
		if _, exists := session.peers[mirror.peer.id]; !exists {
			return nil, fmt.Errorf("mirror daemon %s has not discovered its peer", daemon.DaemonName)
		}
		id := watchers[session.address]
		if id == "" {
			return nil, fmt.Errorf("mirror daemon %s filesystem session %q is not a native watcher", daemon.DaemonName, session.address)
		}
		if ids[id] {
			return nil, fmt.Errorf("owned mirror daemons share filesystem watcher instance %s", id)
		}
		ids[id] = true
	}
	if len(watchers) != len(ids) {
		return nil, fmt.Errorf("mirrored filesystem has %d native watchers but only %d belong to this fixture; wait for retired instances or remove foreign mirror processes", len(watchers), len(ids))
	}
	return ids, nil
}

func parseCephFSMirrorWatchers(data []byte) (map[string]string, error) {
	watchers := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 || !strings.HasPrefix(fields[0], "watcher=") || !strings.HasPrefix(fields[1], "client.") || !strings.HasPrefix(fields[2], "cookie=") {
			return nil, fmt.Errorf("invalid native CephFS mirror watcher entry %q", line)
		}
		address, id := strings.TrimPrefix(fields[0], "watcher="), strings.TrimPrefix(fields[1], "client.")
		gid, err := strconv.ParseUint(id, 10, 64)
		if err != nil || gid == 0 || address == "" {
			return nil, fmt.Errorf("invalid native CephFS mirror watcher identity %q", line)
		}
		if previous := watchers[address]; previous != "" && previous != id {
			return nil, fmt.Errorf("ambiguous native CephFS mirror watcher address %q", address)
		}
		watchers[address] = id
	}
	return watchers, nil
}

func cephFSMirrorPolicyKnowsInstances(data []byte, ids map[string]bool) error {
	var distribution struct {
		Mapping map[string]string `json:"mapping"`
	}
	if err := json.Unmarshal(data, &distribution); err != nil {
		return fmt.Errorf("decode native CephFS mirror policy distribution: %w", err)
	}
	if len(distribution.Mapping) != len(ids) {
		return fmt.Errorf("native CephFS mirror policy has %d instances; expected exactly %d current owned filesystem watchers", len(distribution.Mapping), len(ids))
	}
	for id := range ids {
		if _, present := distribution.Mapping[id]; !present {
			return fmt.Errorf("native CephFS mirror policy has not discovered owned instance %s", id)
		}
	}
	return nil
}

func countCephFSMirrorRegistrations(data []byte, filesystem, peerID string, ownedIDs map[string]bool) (int, error) {
	var statuses []struct {
		DaemonID    uint64 `json:"daemon_id"`
		Filesystems []struct {
			Name  string `json:"name"`
			Peers []struct {
				UUID string `json:"uuid"`
			} `json:"peers"`
		} `json:"filesystems"`
	}
	if err := json.Unmarshal(data, &statuses); err != nil {
		return 0, fmt.Errorf("decode native CephFS mirror daemon registrations: %w", err)
	}
	registered := make(map[uint64]bool)
	for _, status := range statuses {
		if !ownedIDs[strconv.FormatUint(status.DaemonID, 10)] {
			continue
		}
		for _, fs := range status.Filesystems {
			if fs.Name != filesystem {
				continue
			}
			for _, peer := range fs.Peers {
				if peer.UUID == peerID {
					registered[status.DaemonID] = true
				}
			}
		}
	}
	return len(registered), nil
}
