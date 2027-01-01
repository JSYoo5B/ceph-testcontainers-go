package mirror

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// RefreshMonitorConfig updates only the source-local mon_host in every current
// owned daemon's ceph.conf, including stopped daemons. Other configuration and
// keyrings are retained. It does not restart processes, update remote peer
// bootstrap metadata or change directory assignments. Successful copies remain
// on partial failure; retry with a fresh context. External file writers must
// not race this operation. The operation has a two-minute limit.
//
// A changed filesystem, metadata pool or peer identity matches both
// ceph.ErrInvalidRequest and IsObservationGuard. Such a change found before the
// first copy leaves every file as it was; one found by the check after the
// copies is returned although the files were updated.
//
//purpose:condition
func (mirror *Container) RefreshMonitorConfig(ctx context.Context) error {
	return mirror.refreshMonitorConfig(ctx, func(ctx context.Context, client testcontainers.Container) error {
		return mirror.pair.source.RefreshClientMonitorConfig(ctx, client)
	})
}

func (mirror *Container) refreshMonitorConfig(ctx context.Context, refresh func(context.Context, testcontainers.Container) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.confirmCephFSRefreshHandle(true); err != nil {
		return err
	}
	if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
		return err
	}
	var errs []error
	seen := make(map[string]bool)
	for _, daemon := range mirror.roster.daemons {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if daemon == nil {
			errs = append(errs, cephFSRefusal("owned CephFS mirror daemon is unavailable"))
			continue
		}
		if err := clusterutil.LockMutex(ctx, &daemon.mu); err != nil {
			errs = append(errs, err)
			break
		}
		if !daemon.removed {
			if daemon.Container == nil || daemon.GetContainerID() == "" {
				errs = append(errs, cephFSRefusal("owned CephFS mirror container identity is unavailable"))
			} else if id := daemon.GetContainerID(); !seen[id] {
				seen[id] = true
				if err := refresh(ctx, daemon); err != nil {
					errs = append(errs, fmt.Errorf("refresh CephFS mirror daemon %s: %w", daemon.DaemonName, err))
				}
			}
		}
		daemon.mu.Unlock()
	}
	if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(append(errs, ctx.Err())...)
}

// RefreshPeerMonitorConfig updates only mon_host in this fixture's existing
// peer config-key. It retains the peer UUID, credentials, destination FSID and
// all other fields. Existing native replayers read these values at initialization;
// callers stop and cold-start their daemons when they need the new bootstrap.
// This method does not mutate process state, auth, peer membership or snapshots.
// A failed write can have applied: successful changes remain and retries skip
// a config-key already holding the current addresses. External config-key writers
// must not race this operation. The operation has a two-minute limit.
//
// A changed filesystem, metadata pool, peer or destination cluster identity
// matches both ceph.ErrInvalidRequest and IsObservationGuard. Such a change
// found before the write copies no file and writes no config-key.
//
//purpose:condition
func (mirror *Container) RefreshPeerMonitorConfig(ctx context.Context) error {
	return mirror.refreshPeerMonitorConfig(ctx, func(ctx context.Context) (string, error) {
		observer, err := ceph.Observe(mirror.pair.destination)
		if err != nil {
			return "", err
		}
		return observer.MonitorBootstrapAddresses(ctx)
	})
}

func (mirror *Container) refreshPeerMonitorConfig(ctx context.Context, addresses func(context.Context) (string, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.confirmCephFSRefreshHandle(true); err != nil {
		return err
	}
	if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
		return err
	}
	identity, err := mirror.readCephFSRemoteMonitorIdentity(ctx, addresses)
	if err != nil {
		return err
	}
	key := "cephfs/mirror/peer/" + mirror.pair.sourceFilesystem + "/" + mirror.peer.id
	data, err := mirror.pair.source.Ceph(ctx, "config-key", "get", key)
	if err != nil {
		return cephFSObserveQuery("read owned CephFS peer bootstrap configuration", err)
	}
	fields, err := decodeCephFSBootstrapFields(data, identity.FSID, false)
	if err != nil {
		return err
	}
	var oldHosts string
	_ = json.Unmarshal(fields["mon_host"], &oldHosts)
	var writeErr error
	if oldHosts != identity.Addresses {
		fields["mon_host"], _ = json.Marshal(identity.Addresses)
		updated, _ := json.Marshal(fields)
		if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
			return err
		}
		writeErr = writeCephFSOwnedPeerConfig(ctx, mirror.pair.source, key, updated)
		if err := ctx.Err(); err != nil {
			return errors.Join(writeErr, err)
		}
		after, err := mirror.pair.source.Ceph(ctx, "config-key", "get", key)
		if err != nil {
			return errors.Join(writeErr, cephFSObserveQuery("confirm owned CephFS peer bootstrap configuration", err))
		}
		confirmed, err := decodeCephFSBootstrapFields(after, identity.FSID, false)
		if err != nil {
			return errors.Join(writeErr, err)
		}
		if !cephFSBootstrapFieldsEqual(fields, confirmed) {
			if writeErr != nil {
				// The write may not have applied, so the difference does not
				// show another writer.
				return errors.Join(writeErr, cephFSObserveGuard("CephFS peer bootstrap configuration changed during refresh"))
			}
			return cephFSRefusal("CephFS peer bootstrap configuration changed during refresh")
		}
	}
	if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
		return errors.Join(writeErr, err)
	}
	after, err := mirror.readCephFSRemoteMonitorIdentity(ctx, addresses)
	if err != nil {
		return errors.Join(writeErr, err)
	}
	if after != identity {
		return errors.Join(writeErr, cephFSRefusal("CephFS destination monitor identity changed during refresh"))
	}
	return errors.Join(writeErr, ctx.Err())
}

// The bootstrap contains an auth key. Keep its payload out of process argv,
// command hooks and native CLI error strings, including after cancellation.
func writeCephFSOwnedPeerConfig(ctx context.Context, source *ceph.Container, key string, data []byte) (returnErr error) {
	control, err := source.ControlContainer(ctx)
	if err != nil {
		return cephFSObserveQuery("select CephFS source control handle", err)
	}
	if control == nil {
		return cephFSRefusal("CephFS source control container is unavailable")
	}
	file := "/tmp/tc-cephfs-peer-refresh-" + uuid.NewString() + ".json"
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := multicluster.Exec(cleanupCtx, control, "rm", "-f", "--", file); err != nil {
			returnErr = errors.Join(returnErr, cephFSObserveQuery("remove CephFS peer bootstrap temporary file", err))
		}
	}()
	if err := control.CopyToContainer(ctx, data, file, 0o600); err != nil {
		return cephFSObserveQuery("copy CephFS peer bootstrap temporary file", servicehook.ClassifyExec(ctx, err))
	}
	if _, err := source.Ceph(ctx, "config-key", "set", key, "-i", file); err != nil {
		return cephFSObserveQuery("write owned CephFS peer bootstrap configuration", err)
	}
	return ctx.Err()
}

func (mirror *Container) confirmCephFSRefreshHandle(requirePeer bool) error {
	if mirror.pair.source == nil || mirror.pair.destination == nil || mirror.pair.sourceFilesystemID <= 0 || mirror.pair.destinationFilesystemID <= 0 {
		return cephFSRefusal("CephFS mirror original filesystem identities are unavailable")
	}
	if requirePeer && (mirror.peer.id == "" || mirror.peer.pendingImport != nil) {
		return cephFSRefusal("CephFS mirror owned peer identity is unavailable")
	}
	return nil
}

func (mirror *Container) checkCephFSRefreshFilesystems(ctx context.Context) error {
	if err := mirror.checkCephFSOriginalFilesystemIdentities(ctx, "read original CephFS bootstrap filesystem", "CephFS original bootstrap filesystem or metadata pool identity differs"); err != nil {
		return err
	}
	return ctx.Err()
}

type cephFSRemoteMonitorIdentity struct{ FSID, Addresses string }

func (mirror *Container) readCephFSRemoteMonitorIdentity(ctx context.Context, addresses func(context.Context) (string, error)) (cephFSRemoteMonitorIdentity, error) {
	var result cephFSRemoteMonitorIdentity
	current, err := addresses(ctx)
	if err != nil {
		return result, cephFSObserveQuery("read original CephFS destination monitor bootstrap", err)
	}
	if current == "" || strings.ContainsAny(current, "\x00\r\n") {
		return result, cephFSObserveGuard("CephFS destination monitor bootstrap is unavailable")
	}
	data, err := mirror.pair.destination.Ceph(ctx, "fsid")
	if err != nil {
		return result, cephFSObserveQuery("read CephFS destination cluster identity", err)
	}
	fsid := strings.TrimSpace(string(data))
	if !naming.ValidUUID(fsid, naming.CanonicalOrNilUUID) {
		return result, cephFSObserveGuard("decode CephFS destination cluster identity")
	}
	return cephFSRemoteMonitorIdentity{FSID: fsid, Addresses: current}, ctx.Err()
}

func normalizeCephFSBootstrapToken(token string, peer cephFSPeerIdentity, identity cephFSRemoteMonitorIdentity) (string, error) {
	if len(token) > 1<<20 {
		return "", cephFSObserveGuard("CephFS bootstrap token is oversized")
	}
	data, err := base64.StdEncoding.DecodeString(token)
	if err != nil {
		return "", cephFSObserveGuard("decode CephFS destination bootstrap token")
	}
	fields, err := decodeCephFSBootstrapFields(data, identity.FSID, true)
	if err != nil {
		return "", err
	}
	for key, expected := range map[string]string{"user": peer.ClientName, "site_name": peer.SiteName, "filesystem": peer.FilesystemName} {
		var actual string
		_ = json.Unmarshal(fields[key], &actual)
		if expected == "" || actual != expected {
			return "", cephFSObserveGuard("CephFS bootstrap token destination differs")
		}
	}
	if identity.Addresses == "" || strings.ContainsAny(identity.Addresses, "\x00\r\n") {
		return "", cephFSObserveGuard("CephFS destination monitor bootstrap is unavailable")
	}
	fields["mon_host"], _ = json.Marshal(identity.Addresses)
	updated, _ := json.Marshal(fields)
	return base64.StdEncoding.EncodeToString(updated), nil
}

func decodeCephFSBootstrapFields(data []byte, expectedFSID string, token bool) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if len(data) > 1<<20 || json.Unmarshal(data, &fields) != nil || fields == nil {
		return nil, cephFSObserveGuard("decode CephFS peer bootstrap configuration object")
	}
	required := []string{"fsid", "key", "mon_host"}
	if token {
		required = append(required, "user", "site_name", "filesystem")
	}
	for _, name := range required {
		var value *string
		if json.Unmarshal(fields[name], &value) != nil || value == nil || *value == "" {
			return nil, cephFSObserveGuard("decode CephFS peer bootstrap identity fields")
		}
	}
	var fsid string
	_ = json.Unmarshal(fields["fsid"], &fsid)
	if !naming.ValidUUID(fsid, naming.CanonicalOrNilUUID) {
		return nil, cephFSObserveGuard("CephFS peer bootstrap cluster identity differs")
	}
	if fsid != expectedFSID {
		return nil, cephFSRefusal("CephFS peer bootstrap cluster identity differs")
	}
	return fields, nil
}

func cephFSBootstrapFieldsEqual(a, b map[string]json.RawMessage) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return bytes.Equal(left, right)
}
