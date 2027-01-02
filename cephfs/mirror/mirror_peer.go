package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// peerIdentity is the destination the owned peer must name.
func (p cephFSMirrorPair) peerIdentity() cephFSPeerIdentity {
	return cephFSPeerIdentity{ClientName: p.destinationClient, SiteName: p.destinationSite, FilesystemName: p.destinationFilesystem}
}

// cephFSMirrorPeer is the peer a mirror owns: its native UUID, empty when
// none is owned, and the destination identity of an import whose outcome is
// not yet known.
type cephFSMirrorPeer struct {
	id            string
	pendingImport *cephFSPeerIdentity
}

// peer_list in Tentacle's mgr mirroring/fs/snapshot_mirror.py reports
// UUID -> {client_name, site_name, fs_name}. site_name is the remote cluster
// name; unlike the daemon's status JSON, this command does not use cluster_name.
type cephFSPeerIdentity struct {
	ClientName     string `json:"client_name"`
	SiteName       string `json:"site_name"`
	FilesystemName string `json:"fs_name"`
}

// PeerIDs lists configured source filesystem peers in UUID order. These are
// monitor policies, not a guarantee that daemon synchronization has stopped.
// The original filesystem names and native identities must still match.
//
//purpose:observation
func (mirror *Container) PeerIDs(ctx context.Context) ([]string, error) {
	if err := mirror.lock(ctx); err != nil {
		return nil, err
	}
	defer mirror.mu.Unlock()
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return nil, err
	}
	peers, err := mirror.peerRecords(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func (mirror *Container) peerRecords(ctx context.Context) (map[string]cephFSPeerIdentity, error) {
	if mirror.pair.source == nil {
		return nil, servicehook.Invalid(errors.New("CephFS mirror is not initialized"))
	}
	return readPeerList(ctx, mirror.pair, "list CephFS mirror peers")
}

// RemovePeer unregisters only the peer this mirror bootstrapped. It requires
// the peer UUID so a stale request cannot remove a replacement. It preserves
// destination data, snapshots and credentials. Daemon changes are asynchronous;
// policy acknowledgement does not prove native replayer teardown. For a retained
// strict same-session drain receipt, use BeginPeerRemoval and WaitDrained.
// The original filesystem names and native identities must still match.
//
//purpose:condition,lifetime
func (mirror *Container) RemovePeer(ctx context.Context, id string) error {
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardPendingAddition(); err != nil {
		return err
	}
	if mirror.ops.peerRemoval != nil && mirror.ops.peerRemoval.scope.peerID == id && !mirror.ops.peerRemoval.completed {
		if mirror.ops.peerRemoval.processQuiescenceAcknowledged {
			return mirror.ops.peerRemoval.confirmAcknowledgedProcessPolicy(ctx)
		}
		if err := mirror.ops.peerRemoval.checkHandle(); err != nil {
			return err
		}
		return mirror.ops.peerRemoval.resume(ctx)
	}
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if id == "" || id != mirror.peer.id {
		return cephFSRefusal("CephFS mirror does not own this peer")
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	mirror.ops.supersedePeerDirectoryAddition(id)
	if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "peer_remove", mirror.pair.sourceFilesystem, id); err != nil {
		return fmt.Errorf("remove CephFS mirror peer: %w", err)
	}
	mirror.peer.id = ""
	return nil
}

// RebootstrapPeer creates a new destination token and imports it into the same
// source filesystem, retaining previously mirrored snapshots. The destination
// and credentials are those configured during construction. Ceph currently
// supports one peer, so existing source policies are refused rather than taken
// over. After RemovePeer, callers must first verify daemon synchronization has
// stopped as described in the CephFS mirroring documentation.
// If import or its subsequent peer lookup fails, retry with a fresh context.
// A pending import is reconciled only against the exact destination identity
// this mirror attempted to bootstrap, using the server-assigned peer UUID.
// Current source MGR candidates receive peer-network access before import,
// including replacements added after the mirror was constructed.
// The operation has a two-minute limit, subject to an earlier caller deadline.
//
//purpose:condition
func (mirror *Container) RebootstrapPeer(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := mirror.lock(ctx); err != nil {
		return "", err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return "", err
	}
	if err := mirror.requirePair(); err != nil {
		return "", err
	}
	if err := mirror.checkBootstrapFilesystems(ctx); err != nil {
		return "", err
	}
	if err := mirror.attachManagers(ctx); err != nil {
		return "", err
	}
	peers, err := mirror.peerRecords(ctx)
	if err != nil {
		return "", err
	}
	if len(peers) != 0 {
		if mirror.peer.pendingImport == nil {
			return "", servicehook.Invalid(errors.New("remove the existing CephFS mirror peer before bootstrapping"))
		}
		return mirror.reconcilePendingPeer(peers)
	}
	expected := mirror.peer.pendingImport
	if expected == nil {
		identity := mirror.pair.peerIdentity()
		expected = &identity
	}
	token, err := mirror.createPeerBootstrapToken(ctx, expected)
	if err != nil {
		return "", err
	}
	// An error from Exec cannot prove the manager did not apply the command.
	// Keep the attempted identity before import, including on import failure.
	mirror.peer.pendingImport = expected
	if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "peer_bootstrap", "import", mirror.pair.sourceFilesystem, token); err != nil {
		return "", cephFSObserveQuery("import destination CephFS peer", err)
	}
	if err := mirror.checkBootstrapFilesystems(ctx); err != nil {
		return "", err
	}
	peers, err = mirror.peerRecords(ctx)
	if err != nil {
		return "", err
	}
	return mirror.reconcilePendingPeer(peers)
}

// checkBootstrapFilesystems requires that both clusters still have the recorded
// filesystems and metadata pools while a peer is bootstrapped. Container.mu is
// held.
func (mirror *Container) checkBootstrapFilesystems(ctx context.Context) error {
	if _, _, err := mirror.pair.checkFilesystems(ctx, "read original CephFS bootstrap filesystem", "CephFS original bootstrap filesystem or metadata pool identity differs"); err != nil {
		return err
	}
	return ctx.Err()
}

// createPeerBootstrapToken creates a destination peer bootstrap token for
// expected and rewrites it to carry the destination's current monitors: the
// MGR's warm rados client can report its old mon_host even after all MONs
// roll. The filesystems are rechecked before and after the monitor read and
// the context last. Container.mu is held.
func (mirror *Container) createPeerBootstrapToken(ctx context.Context, expected *cephFSPeerIdentity) (string, error) {
	bootstrap, err := mirror.pair.destination.Ceph(ctx, "fs", "snapshot", "mirror", "peer_bootstrap", "create",
		expected.FilesystemName, expected.ClientName, expected.SiteName)
	if err != nil {
		return "", cephFSObserveQuery("create destination CephFS peer bootstrap token", err)
	}
	var token struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(bootstrap, &token); err != nil || token.Token == "" {
		return "", errors.New("destination did not return a valid CephFS peer bootstrap token")
	}
	if err := mirror.checkBootstrapFilesystems(ctx); err != nil {
		return "", err
	}
	observer, err := ceph.Observe(mirror.pair.destination)
	if err != nil {
		return "", err
	}
	monitors, err := mirror.readCephFSRemoteMonitorIdentity(ctx, observer.MonitorBootstrapAddresses)
	if err != nil {
		return "", err
	}
	normalized, err := normalizeCephFSBootstrapToken(token.Token, mirror.pair.peerIdentity(), monitors)
	if err != nil {
		return "", err
	}
	if err := mirror.checkBootstrapFilesystems(ctx); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return normalized, nil
}

// Called under mirror.mu. A failed match retains the pending identity so a
// later retry can recover, but never grants ownership of an unrelated peer.
func (mirror *Container) reconcilePendingPeer(peers map[string]cephFSPeerIdentity) (string, error) {
	id, err := matchPendingCephFSPeer(peers, mirror.peer.pendingImport)
	if err != nil {
		return "", err
	}
	if mirror.peer.id != id {
		mirror.ops.peerGeneration++
	}
	mirror.peer.id = id
	mirror.peer.pendingImport = nil
	return id, nil
}

func matchPendingCephFSPeer(peers map[string]cephFSPeerIdentity, expected *cephFSPeerIdentity) (string, error) {
	if expected == nil || expected.ClientName == "" || expected.SiteName == "" || expected.FilesystemName == "" {
		return "", errors.New("no CephFS peer import is pending")
	}
	if len(peers) != 1 {
		return "", fmt.Errorf("pending CephFS bootstrap has %d peers, want one", len(peers))
	}
	for id, observed := range peers {
		if observed != *expected {
			return "", errors.New("existing CephFS peer does not match this pending bootstrap destination")
		}
		return id, nil
	}
	return "", errors.New("pending CephFS bootstrap peer disappeared")
}
