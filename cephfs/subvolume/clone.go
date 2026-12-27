package subvolume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/google/uuid"
)

type cloneIncarnation struct {
	Path      string `json:"path"`
	Inode     uint64 `json:"inode"`
	BirthTime string `json:"birth_time"`
}

type cloneMetadata struct {
	cloneIncarnation
	Version     int `json:"version"`
	Type, State string
	Source      map[string]string `json:"source"`
}

// Tentacle's volumes v2 metadata persists the clone's UUID path before it is
// queued; CLI info/getpath intentionally refuse incomplete clones. Read this
// native metadata without changing files, through libcephfs inside the control
// image. This private schema is version checked and unknown versions fail
// conservatively. No native libraries or cgo are linked by the Go module.
// Sources: ceph v20.2.4 volumes/fs/operations/versions/{subvolume_v2,
// metadata_manager}.py and volumes/fs/async_cloner.py.
func readCloneIncarnation(ctx context.Context, v fsbase.VolumeCommands, identity *cloneRecord) (*cloneIncarnation, error) {
	base := path.Join(path.Dir(path.Dir(path.Dir(identity.source.subvolume.Path))), nativeGroup(identity.group), identity.name)
	control, err := v.Cluster().ClientContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("select CephFS clone CLI container: %w", err)
	}
	data, err := servicehook.Command(ctx, control, "python3", "-c", cloneIdentityScript, v.Name(), base)
	if err != nil {
		return nil, fmt.Errorf("read native clone incarnation: %w", err)
	}
	var metadata cloneMetadata
	if err := json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("decode native clone incarnation: %w", err)
	}
	if metadata.Version != 2 || metadata.Type != "clone" || metadata.Inode == 0 || metadata.BirthTime == "" || path.Dir(metadata.Path) != base {
		return nil, cloneIdentityError{errors.New("unsupported or incomplete native clone incarnation")}
	}
	if _, err := uuid.Parse(path.Base(metadata.Path)); err != nil {
		return nil, cloneIdentityError{errors.New("native clone incarnation path is not a UUID")}
	}
	if metadata.State != "pending" && metadata.State != "in-progress" && metadata.State != "complete" && metadata.State != "failed" && metadata.State != "canceled" {
		return nil, cloneIdentityError{errors.New("unsupported native clone incarnation state")}
	}
	source := identity.source.subvolume
	if len(metadata.Source) != 0 && (metadata.Source["volume"] != v.Name() || metadata.Source["group"] != source.Group || metadata.Source["subvolume"] != source.Name || metadata.Source["snapshot"] != identity.source.name) {
		return nil, cloneIdentityRefusal("native clone metadata source does not match this request")
	}
	if metadata.State != "complete" && len(metadata.Source) == 0 {
		return nil, cloneIdentityError{errors.New("incomplete clone has no native source metadata")}
	}
	return &metadata.cloneIncarnation, nil
}

// cloneIdentityError is a successful native read that shows this request's
// filesystem, target incarnation or source names no longer match its record,
// or that its target was removed. A later read cannot undo it, so a clone
// watch ends on it instead of reporting a gap. It keeps the message of the
// refusal it marks.
type cloneIdentityError struct{ error }

func (e cloneIdentityError) Unwrap() error { return e.error }

func cloneIdentityRefusal(message string) error {
	return cloneIdentityError{servicehook.Invalid(errors.New(message))}
}

// cloneIdentityChanged reports a refusal that a later read cannot undo: a
// cloneIdentityError or a filesystem identity change.
func cloneIdentityChanged(err error) bool {
	var drift cloneIdentityError
	return errors.As(err, &drift) || fsbase.IdentityChanged(err)
}

func nativeGroup(group string) string {
	if group == "" {
		return "_nogroup"
	}
	return group
}

func checkCloneIncarnation(ctx context.Context, fs *fsbase.Core, identity *cloneRecord) error {
	if identity.incarnation == nil {
		return cloneIdentityRefusal("clone has no submission-confirmed native incarnation; inspect it through Ceph")
	}
	current, err := readCloneIncarnation(ctx, fs.Volumes(), identity)
	if err != nil {
		return err
	}
	if *current != *identity.incarnation {
		return cloneIdentityRefusal("native clone UUID, inode or birth time was replaced; refusing mutation")
	}
	return nil
}

// checkedStatus verifies the captured native incarnation and then reads the
// native status. The caller holds the subvolume operation gate.
func (identity *cloneRecord) checkedStatus(ctx context.Context, fs *fsbase.Core, fsID int64) (*CloneStatus, error) {
	if identity.removed {
		return nil, cloneIdentityRefusal("partial clone target was removed by Clone.RemovePartial")
	}
	if identity.subvolume != nil && identity.subvolume.identity.Removed {
		return nil, cloneIdentityRefusal("completed clone subvolume has been removed")
	}
	if err := checkCloneIncarnation(ctx, fs, identity); err != nil {
		return nil, err
	}
	return cloneStatus(ctx, fs, fsID, identity)
}

func cloneSourceDetached(ctx context.Context, fs *fsbase.Core, fsID int64, identity *cloneRecord) (bool, error) {
	info, err := checkSnapshotIdentity(ctx, fs, fsID, identity.source)
	if err != nil {
		return false, err
	}
	if info.OrphanClonesCount != 0 {
		return false, errors.New("source snapshot has unresolved orphan clones")
	}
	for _, pending := range info.PendingClones {
		if pending.Name == identity.name && pending.GroupName == identity.group {
			return false, nil
		}
	}
	// Without names, a pending clone of this snapshot can be this one.
	return !info.HasPendingClones || len(info.PendingClones) != 0, nil
}

// Cancel requests native cancellation of an owned pending or
// in-progress clone, then waits for canceled state and release of this clone's
// source snapshot protection. Its partial target is retained. A completed or
// failed clone is never treated as successfully canceled. Copied handles share
// identity; a retry after a lost reply first reconciles native canceled state.
// The original source snapshot must still exist. Quincy 17.2.0 to 17.2.3 does
// not name pending clones, so Cancel there waits until the snapshot has none.
// Native external clone/source
// edits must not race this operation; pending UUIDs are read from version-checked
// native volumes metadata captured immediately after submission.
//
//purpose:condition
func (clone *Clone) Cancel(ctx context.Context) error {
	fs, err := clone.filesystem()
	if err != nil {
		return err
	}
	if err := validateCloneHandle(fs, clone); err != nil {
		return err
	}
	timeout := servicehook.StartupTimeout(fs.Cluster())
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	request := true
	for {
		finished, err := clone.cancelStep(ctx, fs, request)
		if err != nil {
			return err
		}
		if finished {
			return nil
		}
		request = false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// cancelStep is one poll of Cancel. It holds the subvolume operation gate only
// for its own step, sends the native cancel on the first poll alone and reports
// whether the clone is canceled with its source detached.
func (clone *Clone) cancelStep(ctx context.Context, fs *fsbase.Core, request bool) (bool, error) {
	ctx, fsID, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return false, err
	}
	defer done()
	identity := clone.identity
	status, err := identity.checkedStatus(ctx, fs, fsID)
	if err != nil {
		return false, err
	}
	if status.State == "canceled" {
		return cloneSourceDetached(ctx, fs, fsID, identity)
	}
	if status.State != "pending" && status.State != "in-progress" {
		return false, servicehook.Invalid(fmt.Errorf("clone is %s; cannot cancel", status.State))
	}
	if _, err := checkSnapshotIdentity(ctx, fs, fsID, identity.source); err != nil {
		return false, err
	}
	if !request {
		return false, nil
	}
	args := fsbase.AppendGroup([]string{"fs", "clone", "cancel", fs.Name(), identity.name}, identity.group)
	if _, err := fs.Cluster().Ceph(ctx, args...); err != nil {
		return false, err
	}
	status, err = cloneStatus(ctx, fs, fsID, identity)
	if err != nil {
		return false, err
	}
	if status.State == "canceled" {
		return cloneSourceDetached(ctx, fs, fsID, identity)
	}
	return false, nil
}

// RemovePartial explicitly removes an owned failed or canceled
// target with native --force. It refuses pending/in-progress/completed clones,
// replaced target incarnations and unresolved source protection. The original
// snapshot must remain present and unchanged. No source data or snapshots are
// removed. Native removal moves the target into asynchronous trash; success
// confirms logical absence, not physical purge completion. A failed command
// retains shared retry state so an unknown successful removal can be reconciled
// without deleting a subsequently recreated same-named target.
//
//purpose:lifetime
func (clone *Clone) RemovePartial(ctx context.Context) error {
	fs, err := clone.filesystem()
	if err != nil {
		return err
	}
	if !clone.identity.submitted {
		return servicehook.Invalid(errors.New("partial clone must have been submitted by this filesystem"))
	}
	ctx, fsID, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return err
	}
	defer done()
	identity := clone.identity
	return removal{
		name: identity.name, removed: &identity.removed, attempted: &identity.removalAttempted,
		list: func() ([]string, error) { return fs.Volumes().SubvolumeNames(ctx, identity.group) },
		verify: func() error {
			status, err := identity.checkedStatus(ctx, fs, fsID)
			if err != nil {
				return err
			}
			if status.State != "failed" && status.State != "canceled" {
				return servicehook.Invalid(fmt.Errorf("clone is %s; only failed or canceled targets support partial cleanup", status.State))
			}
			detached, err := cloneSourceDetached(ctx, fs, fsID, identity)
			if err != nil {
				return err
			}
			if !detached {
				return servicehook.Invalid(errors.New("clone source snapshot is still protected; await cancellation/worker detachment before cleanup"))
			}
			return nil
		},
		remove: func() error {
			args := fsbase.AppendGroup([]string{"fs", "subvolume", "rm", fs.Name(), identity.name}, identity.group)
			_, err := fs.Cluster().Ceph(ctx, append(args, "--force")...)
			return err
		},
		vanished:    cloneIdentityRefusal("partial clone disappeared outside this fixture"),
		unconfirmed: errors.New("partial clone removal was not confirmed"),
	}.reconcile()
}

// cloneIdentityScript prints the native incarnation of the clone under the
// directory named by its second argument.
var cloneIdentityScript = fsbase.LibCephFSScript(`import configparser, json, stat
base = args[0]
fd = fs.open(base + '/.meta', os.O_RDONLY)
try:
    content, offset = [], 0
    while True:
        part = fs.read(fd, offset, 4096)
        if not part: break
        content.append(part)
        offset += len(part)
        if offset > 1048576: raise ValueError('clone metadata too large')
finally:
    fs.close(fd)
metadata = configparser.ConfigParser()
metadata.read_string(b''.join(content).decode('utf-8'))
target = metadata['GLOBAL']['path']
if os.path.dirname(target) != base: raise ValueError('clone path outside expected target')
status = fs.statx(target, cephfs.CEPH_STATX_BTIME | cephfs.CEPH_STATX_INO | cephfs.CEPH_STATX_MODE, cephfs.AT_SYMLINK_NOFOLLOW)
if not stat.S_ISDIR(status['mode']): raise ValueError('clone path is not a directory')
print(json.dumps({'version':int(metadata['GLOBAL']['version']), 'type':metadata['GLOBAL']['type'],
    'state':metadata['GLOBAL']['state'], 'path':target, 'inode':status['ino'],
    'birth_time':status['btime'].isoformat(),
    'source':dict(metadata['source']) if metadata.has_section('source') else {}}))
`)
