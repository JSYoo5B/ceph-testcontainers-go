package mirror

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/perfcounter"
)

const peerCounterGroup = "cephfs_mirror_peers"

// Counters reads one native counter group and its schema from this owned
// daemon's admin socket. The fixture gate waits for ctx, then the
// socket read has at most 30 seconds. It preserves separate labeled rows. Use PeerCounters
// to verify the binding to a particular peer UUID.
//
// The daemon of Quincy has no counter schema command and keeps no mirror
// counters. A cephfs_mirror, cephfs_mirror_mirrored_filesystems or
// cephfs_mirror_peers group is ceph.ErrUnsupported there.
//
//purpose:observation
func (daemon *Daemon) Counters(ctx context.Context, group string) (ceph.CounterSnapshot, error) {
	if err := daemon.lockCounterOwner(ctx); err != nil {
		return ceph.CounterSnapshot{}, err
	}
	defer daemon.owner.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := daemon.lockCounterMember(ctx); err != nil {
		return ceph.CounterSnapshot{}, err
	}
	defer daemon.mu.Unlock()
	return perfcounter.Read(ctx, daemon.Container, "cephfs-mirror."+daemon.registeredName, cephFSMirrorAdminSocket, group)
}

func (daemon *Daemon) lockCounterOwner(ctx context.Context) error {
	if daemon == nil || daemon.owner == nil {
		return cephFSRefusal("CephFS mirror daemon has no owner")
	}
	return daemon.owner.lock(ctx)
}

// lockCounterMember pins membership under the fixture gate and excludes
// Terminate until the caller releases daemon.mu.
func (daemon *Daemon) lockCounterMember(ctx context.Context) error {
	m := daemon.owner
	if err := clusterutil.LockMutex(ctx, &daemon.mu); err != nil {
		return err
	}
	if daemon.removed || !m.roster.has(daemon) || daemon.DaemonName != daemon.registeredName ||
		daemon.Container == nil || daemon.registeredID == "" || daemon.GetContainerID() != daemon.registeredID {
		daemon.mu.Unlock()
		return cephFSRefusal("CephFS mirror daemon is no longer the registered container")
	}
	return nil
}

// PeerCounters records cumulative snapshot operations, sync failures and
// bytes copied by one daemon for the named peer across all its directories.
// AverageSyncTime holds the native sample count and sum in seconds when
// reported. A nil average means unavailable. Zero counts are observations.
type PeerCounters struct {
	DaemonName, ContainerID, StartedAt, SessionAddress                           string
	PeerID                                                                       string
	PeerGeneration                                                               uint64
	SourceFilesystem, DestinationSite, DestinationFilesystem                     string
	SourceFilesystemID                                                           int
	SnapshotsSynced, SnapshotsDeleted, SnapshotsRenamed, SyncFailures, SyncBytes uint64
	AverageSyncTime                                                              *ceph.CounterAverage
}

// PeerCounters checks the owned source filesystem, peer UUID, destination
// and daemon session on both sides of a labeled counter read.
// A missing row matches ceph.ErrCounterMissing. Ambiguous rows and invalid
// fields match ceph.ErrCounterMalformed. A change of session address
// during sampling matches ceph.ErrSampleChanged. The daemon of Quincy keeps
// no peer counters, which is ceph.ErrUnsupported.
//
// The fixture gate waits for ctx, then the session and counter reads have at
// most 30 seconds together.
//
// Start a new baseline after peer rebootstrap, process or session
// replacement, replayer recreation or a counter reset.
// Directory reassignment changes which work contributes to these totals.
// They cannot identify retries or prove a particular checkpoint arrived.
//
//purpose:observation
func (daemon *Daemon) PeerCounters(ctx context.Context, peerID string) (PeerCounters, error) {
	if err := daemon.lockCounterOwner(ctx); err != nil {
		return PeerCounters{}, err
	}
	m := daemon.owner
	defer m.mu.Unlock()
	if err := daemon.lockCounterMember(ctx); err != nil {
		return PeerCounters{}, err
	}
	defer daemon.mu.Unlock()
	if peerID == "" || peerID != m.peer.id || m.peer.pendingImport != nil || !m.pair.identityConfirmed {
		return PeerCounters{}, cephFSRefusal("CephFS mirror does not own this active peer")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	before, err := daemon.counterSession(ctx)
	if err != nil {
		return PeerCounters{}, err
	}
	snapshot, err := perfcounter.Read(ctx, daemon.Container, "cephfs-mirror."+daemon.registeredName, cephFSMirrorAdminSocket, peerCounterGroup)
	if err != nil {
		return PeerCounters{}, err
	}
	after, err := daemon.counterSession(ctx)
	if err != nil {
		return PeerCounters{}, err
	}
	result, err := m.pair.peerCounters(before, after, snapshot.Rows)
	if err != nil {
		return PeerCounters{}, err
	}
	result.PeerID, result.PeerGeneration = peerID, m.ops.peerGeneration
	result.DaemonName, result.ContainerID, result.StartedAt, result.SessionAddress = daemon.DaemonName, snapshot.ContainerID, snapshot.StartedAt, before
	return result, ctx.Err()
}

func (daemon *Daemon) counterSession(ctx context.Context) (string, error) {
	m := daemon.owner
	if err := m.checkCephFSObservedIdentities(ctx); err != nil {
		return "", err
	}
	report, err := readDaemonSession(ctx, daemon, m.pair, "read CephFS mirror counter session")
	if err != nil {
		return "", err
	}
	present, err := checkCephFSOriginalPeer(report.peers, m.peer.id, m.pair.peerIdentity())
	if err != nil {
		return "", err
	}
	if report.failed || !present || report.address == "" {
		return "", cephFSObserveQuery("confirm active CephFS mirror peer session", nil)
	}
	return report.address, nil
}

func (p cephFSMirrorPair) peerCounters(before, after string, rows []ceph.CounterRow) (PeerCounters, error) {
	if before != after {
		return PeerCounters{}, &cephFSObservationError{message: "CephFS mirror session changed during counter read", cause: ceph.ErrSampleChanged, permanent: true}
	}
	var values map[string]ceph.CounterValue
	matches := 0
	for _, row := range rows {
		l := row.Labels
		if l["source_fscid"] == strconv.Itoa(p.sourceFilesystemID) && l["source_filesystem"] == p.sourceFilesystem &&
			l["peer_cluster_name"] == p.destinationSite && l["peer_cluster_filesystem"] == p.destinationFilesystem {
			matches++
			values = row.Values
		}
	}
	if matches == 0 {
		return PeerCounters{}, fmt.Errorf("missing CephFS mirror peer counter row: %w", ceph.ErrCounterMissing)
	}
	if matches > 1 {
		return PeerCounters{}, &cephFSObservationError{message: "ambiguous CephFS mirror peer counter rows", cause: ceph.ErrCounterMalformed, permanent: true}
	}
	result := PeerCounters{SourceFilesystem: p.sourceFilesystem, SourceFilesystemID: p.sourceFilesystemID, DestinationSite: p.destinationSite, DestinationFilesystem: p.destinationFilesystem}
	for key, out := range map[string]*uint64{
		"snaps_synced":  &result.SnapshotsSynced,
		"snaps_deleted": &result.SnapshotsDeleted,
		"snaps_renamed": &result.SnapshotsRenamed,
		"sync_failures": &result.SyncFailures,
		"sync_bytes":    &result.SyncBytes,
	} {
		v := values[key].Integer
		if v == nil {
			return PeerCounters{}, fmt.Errorf("CephFS mirror peer counter %s is missing or not an integer: %w", key, ceph.ErrCounterMalformed)
		}
		*out = *v
	}
	if v, ok := values["avg_sync_time"]; ok {
		if v.Average == nil || (v.Schema.ValueType != nil && *v.Schema.ValueType != "real-integer-pair") || (v.Schema.Type != nil && *v.Schema.Type&1 == 0) {
			return PeerCounters{}, &cephFSObservationError{message: "invalid CephFS mirror avg_sync_time", cause: ceph.ErrCounterMalformed, permanent: true}
		}
		result.AverageSyncTime = v.Average
	}
	return result, nil
}
