package mirror

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/perfcounter"
)

// Counters reads a native counter group on this owned receiver, including
// labeled rows for other images. Per-image groups without counter schema
// return ceph.ErrNotImplemented. The fixture gate waits for ctx, then the
// socket read has at most 30 seconds. Removed or substituted handles fail.
//
//purpose:observation
func (d *Daemon) Counters(ctx context.Context, group string) (ceph.CounterSnapshot, error) {
	if d == nil || d.owner == nil {
		return ceph.CounterSnapshot{}, rbdReceiverRefusal("RBD receiver is unavailable")
	}
	m := d.owner
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return ceph.CounterSnapshot{}, err
	}
	defer m.mu.Unlock()
	ctx, cancel := rbdGateContext(ctx)
	defer cancel()
	return m.receiverCountersLocked(ctx, d.receiverDaemonName, d, group, nil)
}

func (m *Container) receiverCountersLocked(ctx context.Context, name string, expected *Daemon, group string, image *ImageStatus) (ceph.CounterSnapshot, error) {
	witness, err := m.receiverWitness(m.pair.originalReceiverScope(), []string{name}, nil)
	if err != nil {
		return ceph.CounterSnapshot{}, err
	}
	member := witness.members[name]
	if expected != nil && member.daemon != expected || !member.daemon.receiverStartupConfirmed {
		return ceph.CounterSnapshot{}, rbdReceiverGuard("RBD receiver is unconfirmed or replaced")
	}
	if err := clusterutil.LockMutex(ctx, &member.daemon.mu); err != nil {
		return ceph.CounterSnapshot{}, err
	}
	defer member.daemon.mu.Unlock()
	if member.daemon.terminated {
		return ceph.CounterSnapshot{}, rbdReceiverGuard("RBD receiver terminated")
	}
	const socket = "/tmp/rbd-mirror.asok"
	daemon := "rbd-mirror." + name
	sample, err := perfcounter.Read(ctx, member.handle, daemon, socket, group)
	if image == nil || !errors.Is(err, ceph.ErrNotImplemented) {
		return sample, err
	}

	prefix := "rbd_mirror_snapshot_image_"
	fields := map[string]string{"snapshots": "snapshots", "snapshots_time": "sync_time", "replay_bytes": "sync_bytes"}
	if image.Mode == ModeJournal {
		prefix = "rbd_mirror_image_"
		fields = map[string]string{"replay": "entries", "replay_bytes": "replay_bytes", "replay_latency": "replay_latency"}
	}
	spec := rbdMirrorImageSpec(image.Pool, image.DestinationNamespace, image.Name)
	sample, err = perfcounter.ReadCollection(ctx, member.handle, daemon, socket, prefix+spec)
	if err != nil {
		return ceph.CounterSnapshot{}, err
	}
	row := &sample.Rows[0]
	values := make(map[string]ceph.CounterValue)
	for native, key := range fields {
		if value, ok := row.Values[native]; ok {
			values[key] = value
		}
	}
	row.Labels = map[string]string{"pool": image.Pool, "namespace": image.DestinationNamespace, "image": image.Name}
	row.Values = values
	return sample, nil
}

// ImageCounters identifies one owned image replayer and its native row.
// Journal mode emits cumulative Entries and ReplayBytes and ReplayLatency
// (count and sum in seconds). Snapshot mode emits cumulative Snapshots and
// SyncBytes, SyncTime (count and sum in seconds), the most recent sync's
// LastSyncBytes and LastSyncTime (seconds), and LocalTimestamp and
// RemoteTimestamp (Unix seconds). Nil fields were not emitted for this mode.
// A non-nil zero is an observation. Byte counts describe native replay work,
// not payload size or network traffic.
type ImageCounters struct {
	Image                                         ImageStatus
	ContainerID, StartedAt                        string
	Entries, ReplayBytes                          *uint64
	ReplayLatency                                 *ceph.CounterAverage
	Snapshots, SyncBytes, LastSyncBytes           *uint64
	SyncTime                                      *ceph.CounterAverage
	LastSyncTime, LocalTimestamp, RemoteTimestamp *float64
}

// ImageCounters reads one replay-ready image in the configured namespace
// pair. It uses ImageStatus attribution around the read, rejecting a changed
// image or receiver and missing or ambiguous rows. The gate waits for ctx,
// then the read takes at most 30 seconds. A successful call is not atomic.
// Discard a baseline after an identity change, reset or possible replayer
// recreation. A surviving daemon may recreate a row without exposing a new
// generation, even when the new totals have already overtaken the old.
// Without counter schema it matches the exact destination perf collection.
// A pointer suffix such as -0x12 makes the result ambiguous even if it
// names another image. Quincy omits last-sync values and timestamps.
//
//purpose:observation
func (m *Container) ImageCounters(ctx context.Context, imageName string) (ImageCounters, error) {
	if err := validateRBDMirrorObservedImage(imageName); err != nil {
		return ImageCounters{}, err
	}
	if m == nil {
		return ImageCounters{}, rbdReceiverRefusal("RBD mirror fixture is unavailable")
	}
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return ImageCounters{}, err
	}
	defer m.mu.Unlock()
	ctx, cancel := rbdGateContext(ctx)
	defer cancel()
	if m.closed || !m.receiver.setupConfirmed || m.pair.poolIdentities == nil || m.pair.policyIdentities == nil {
		return ImageCounters{}, rbdReceiverRefusal("RBD mirror fixture is not confirmed")
	}
	before, err := m.observeRBDMirrorImageLocked(ctx, imageName, nil, nil, nil)
	if err != nil {
		return ImageCounters{}, err
	}
	if !before.ReplayReady {
		return ImageCounters{}, fmt.Errorf("RBD image has no replay-ready owned receiver: %w", ceph.ErrSampleChanged)
	}
	group := "rbd_mirror_" + string(before.Mode) + "_image"
	snapshot, err := m.receiverCountersLocked(ctx, before.DaemonName, nil, group, &before)
	if err != nil {
		return ImageCounters{}, err
	}
	after, err := m.observeRBDMirrorImageLocked(ctx, imageName, nil, nil, nil)
	if err != nil {
		return ImageCounters{}, err
	}
	return selectImageCounters(before, after, snapshot)
}

func selectImageCounters(before, after ImageStatus, snapshot ceph.CounterSnapshot) (ImageCounters, error) {
	if !before.ReplayReady || !after.ReplayReady || before.GlobalID != after.GlobalID || before.SourceImageID != after.SourceImageID || before.DestinationImageID != after.DestinationImageID || before.Mode != after.Mode || before.DaemonName != after.DaemonName || before.InstanceID != after.InstanceID {
		return ImageCounters{}, fmt.Errorf("RBD replay assignment or image: %w", ceph.ErrSampleChanged)
	}
	labels := map[string]string{"pool": before.Pool, "namespace": before.DestinationNamespace, "image": before.Name}
	var values map[string]ceph.CounterValue
	matched := false
	for _, row := range snapshot.Rows {
		if !maps.Equal(row.Labels, labels) {
			continue
		}
		if matched {
			return ImageCounters{}, fmt.Errorf("ambiguous RBD image counter rows: %w", ceph.ErrCounterMalformed)
		}
		matched = true
		values = row.Values
	}
	if !matched {
		return ImageCounters{}, fmt.Errorf("RBD image row: %w", ceph.ErrCounterMissing)
	}
	result := ImageCounters{Image: before, ContainerID: snapshot.ContainerID, StartedAt: snapshot.StartedAt}
	if before.Mode == ModeJournal {
		result.Entries = values["entries"].Integer
		result.ReplayBytes = values["replay_bytes"].Integer
		result.ReplayLatency = values["replay_latency"].Average
		if result.Entries == nil || result.ReplayBytes == nil || result.ReplayLatency == nil {
			return ImageCounters{}, fmt.Errorf("missing or malformed RBD journal counters: %w", ceph.ErrCounterMalformed)
		}
	} else {
		result.Snapshots = values["snapshots"].Integer
		result.SyncBytes = values["sync_bytes"].Integer
		result.SyncTime = values["sync_time"].Average
		result.LastSyncBytes = values["last_sync_bytes"].Integer
		result.LastSyncTime = values["last_sync_time"].Real
		result.LocalTimestamp = values["local_timestamp"].Real
		result.RemoteTimestamp = values["remote_timestamp"].Real
		if result.Snapshots == nil || result.SyncBytes == nil || result.SyncTime == nil {
			return ImageCounters{}, fmt.Errorf("missing or malformed RBD snapshot counters: %w", ceph.ErrCounterMalformed)
		}
		for _, key := range []string{"last_sync_time", "local_timestamp", "remote_timestamp"} {
			if value, ok := values[key]; ok && value.Real == nil {
				return ImageCounters{}, fmt.Errorf("malformed RBD time counter: %w", ceph.ErrCounterMalformed)
			}
		}
		if _, ok := values["last_sync_bytes"]; ok && result.LastSyncBytes == nil {
			return ImageCounters{}, fmt.Errorf("malformed RBD last sync bytes: %w", ceph.ErrCounterMalformed)
		}
	}
	return result, nil
}
