package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// SourceCheckpoint is one source snapshot captured by
// Container.CaptureSourceSnapshot. It keeps the snapshot ID that the source
// reported, the source and destination filesystems, the peer and the
// registration of the mirrored directory. It never takes a new ID for its
// name. A zero SourceCheckpoint is refused.
type SourceCheckpoint struct {
	snapshot  Snapshot
	directory string
	pin       directoryObservationPin
}

// Snapshot returns the captured source snapshot ID and name.
//
//purpose:observation
func (c *SourceCheckpoint) Snapshot() Snapshot {
	if c == nil {
		return Snapshot{}
	}
	return c.snapshot
}

// SourceNameState is what the last source read of a SourceCheckpoint found
// under the snapshot's name.
type SourceNameState string

const (
	// SourceNameUnread means that the wait ended before a source read, for
	// example because the directory registration changed.
	SourceNameUnread SourceNameState = ""
	// SourceNameCurrent means that the name still has the captured ID.
	SourceNameCurrent SourceNameState = "current"
	// SourceNameReplaced means that the name has another ID.
	SourceNameReplaced SourceNameState = "replaced"
	// SourceNameAbsent means that the source has no snapshot of that name.
	SourceNameAbsent SourceNameState = "absent"
	// SourceNameUnavailable means that the source could not be read. It says
	// nothing about the snapshot.
	SourceNameUnavailable SourceNameState = "unavailable"
)

// CheckpointStatus is the last observation of SourceCheckpoint.WaitSynced.
type CheckpointStatus struct {
	// Directory is the mirror's report. Its DaemonProblems names owned
	// members that could not be observed, also after a successful wait.
	Directory DirectoryStatus
	// Source is the result of the source read that followed Directory.
	Source SourceNameState
	// SourceSnapshot is what that read found under the name: the captured
	// snapshot, its replacement, or nil without a snapshot.
	SourceSnapshot *Snapshot
}

// CaptureSourceSnapshot reads the ID of the snapshot name of an owned
// directory from the source filesystem and binds it to the current directory
// registration and peer. It mounts the source with libcephfs in the source
// cluster's client container and does not ask a mirror daemon, so it also
// works while the receivers are stopped.
//
// Capture the snapshot right after creating it and keep the result across the
// service action. A missing snapshot matches fs.ErrNotExist. A client image
// without the Python cephfs binding is ceph.ErrImageCapability. One call takes
// at most 30 seconds. The test creates and removes the snapshots.
//
//purpose:observation
func (mirror *Container) CaptureSourceSnapshot(ctx context.Context, directory, name string) (*SourceCheckpoint, error) {
	directory, err := normalizeMirrorDirectory(directory)
	if err != nil {
		return nil, err
	}
	if !validSnapshotName(name) {
		return nil, cephFSRefusal("CephFS source checkpoint requires a valid snapshot name")
	}
	if mirror == nil {
		return nil, cephFSRefusal("CephFS mirror fixture is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c := &SourceCheckpoint{directory: directory, pin: directoryObservationPin{mirror: mirror, directory: directory}}
	found, err := c.readSource(ctx, name)
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, &cephFSObservationError{message: "CephFS source has no snapshot of that name", cause: fs.ErrNotExist, permanent: true}
	}
	c.snapshot = *found
	return c, nil
}

// WaitSynced waits until the directory's live daemon reports exactly the
// captured snapshot as last synced and a source read made after that report
// still finds the captured ID under the name. Another ID, a newer last
// snapshot, a snapshot that is still syncing and counters do not match.
//
// Each attempt reads the mirror and then the source, and the two reads are not
// atomic. The snapshot can be replaced after the source read. The result says
// nothing about the destination: read the snapshot there and compare its bytes
// separately.
//
// On an error the returned status is the last attempt that the context did not
// cut short, with Directory.Ready false:
//   - IsObservationGuard(err) with Source SourceNameReplaced or
//     SourceNameAbsent: the captured snapshot is gone, so the wait ended.
//   - IsObservationGuard(err) with another Source: the filesystem, the peer or
//     the directory registration was replaced since the capture, or a report
//     was malformed.
//   - context.DeadlineExceeded: no match within four minutes or the caller's
//     deadline. Source SourceNameUnavailable means that the source could not be
//     confirmed, even if the mirror reported the snapshot. The error keeps the
//     last query failure.
//   - context.Canceled: the caller ended the wait.
//
// A stopped or restarted receiver does not end the wait.
//
//purpose:observation
func (c *SourceCheckpoint) WaitSynced(ctx context.Context) (CheckpointStatus, error) {
	var result CheckpointStatus
	if c == nil || c.pin.mirror == nil || c.snapshot.ID == 0 {
		return result, cephFSRefusal("CephFS source checkpoint was not captured")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	_, err := waitCephFSObservedDirectory(ctx, time.Second, func(ctx context.Context) (DirectoryStatus, error) {
		status, source, found, err := c.observe(ctx)
		// An attempt that the end of the context cut short says less than the
		// one before it.
		if ctx.Err() == nil || result.Directory.SourceFilesystemID == 0 {
			result = CheckpointStatus{Directory: status, Source: source, SourceSnapshot: found}
		}
		return status, err
	}, func(status DirectoryStatus) bool {
		return status.Ready && status.LastSyncedSnapshot != nil && *status.LastSyncedSnapshot == c.snapshot
	})
	if err != nil {
		result.Directory.Ready = false
	}
	return result, err
}

// observe reads the mirror's report and then the source name. A failed or
// contradicting source read is an error of the attempt, so a matching report
// alone never completes the wait.
func (c *SourceCheckpoint) observe(ctx context.Context) (DirectoryStatus, SourceNameState, *Snapshot, error) {
	status, err := c.readMirror(ctx)
	if errors.Is(err, errCephFSObservationGuard) {
		return status, SourceNameUnread, nil, err
	}
	source, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	found, sourceErr := c.readSource(source, c.snapshot.Name)
	switch {
	case errors.Is(sourceErr, errCephFSObservationGuard):
		return status, SourceNameUnread, nil, errors.Join(sourceErr, err)
	case sourceErr != nil:
		return status, SourceNameUnavailable, nil, errors.Join(sourceErr, err)
	case found == nil:
		return status, SourceNameAbsent, nil, errors.Join(cephFSObserveGuard("CephFS source no longer has the captured snapshot"), err)
	case *found != c.snapshot:
		return status, SourceNameReplaced, found, errors.Join(cephFSObserveGuard("CephFS source snapshot name now has another ID"), err)
	}
	return status, SourceNameCurrent, found, err
}

func (c *SourceCheckpoint) readMirror(ctx context.Context) (DirectoryStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := c.pin.running(ctx); err != nil {
		return DirectoryStatus{}, err
	}
	return c.pin.mirror.directoryStatus(ctx, c.directory, c.pin.admit)
}

// readSource reads the ID of name on the source filesystem, nil when the
// source confirms that it does not exist. Container.mu is held, so the
// admitted registration and peer cannot change through the fixture during the
// read. The mount reports its own filesystem ID, which must be the recorded
// one.
func (c *SourceCheckpoint) readSource(ctx context.Context, name string) (*Snapshot, error) {
	mirror := c.pin.mirror
	if err := c.pin.running(ctx); err != nil {
		return nil, err
	}
	if err := mirror.lock(ctx); err != nil {
		return nil, err
	}
	defer mirror.mu.Unlock()
	if err := c.pin.admit(ctx); err != nil {
		return nil, err
	}
	if err := mirror.requireObservedIdentities(); err != nil {
		return nil, err
	}
	if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
		return nil, err
	}
	client, err := mirror.pair.source.ClientContainer(ctx)
	if err != nil {
		return nil, cephFSObserveQuery("select CephFS source client container", err)
	}
	data, err := multicluster.Exec(ctx, client, "python3", "-c", sourceSnapshotScript, mirror.pair.sourceFilesystem, c.directory, name)
	if err != nil {
		return nil, cephFSObserveQuery("read CephFS source snapshot", err)
	}
	return decodeSourceSnapshot(data, mirror.pair.sourceFilesystemID, name)
}

// sourceSnapshotScript prints one JSON object: the filesystem ID of its mount
// with the snapshot ID, or null for a name that does not exist.
const sourceSnapshotScript = `import json, os, sys
try:
    import cephfs
except ImportError:
    print(json.dumps({'unsupported': True}))
    sys.exit(0)
filesystem, directory, name = [os.fsencode(arg) for arg in sys.argv[1:]]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '20')
fs.mount(filesystem_name=filesystem)
try:
    try:
        snapshot = fs.snap_info(directory.rstrip(b'/') + b'/.snap/' + name)['id']
    except cephfs.ObjectNotFound:
        snapshot = None
    print(json.dumps({'filesystem_id': fs.get_fscid(), 'snapshot_id': snapshot}))
finally:
    fs.shutdown()
`

// decodeSourceSnapshot requires the recorded filesystem ID and either a valid
// snapshot ID or an explicit null, which is a confirmed absence.
func decodeSourceSnapshot(data []byte, filesystemID int, name string) (*Snapshot, error) {
	var native struct {
		Unsupported  bool            `json:"unsupported"`
		FilesystemID *int            `json:"filesystem_id"`
		SnapshotID   json.RawMessage `json:"snapshot_id"`
	}
	malformed := func() error { return cephFSObserveGuard("decode CephFS source snapshot identity") }
	if strictjson.Decode(data, &native, strictjson.Options{}) != nil {
		return nil, malformed()
	}
	if native.Unsupported {
		return nil, &cephFSObservationError{message: "the source client image has no Python cephfs binding", cause: ceph.ErrImageCapability, permanent: true}
	}
	if native.FilesystemID == nil || len(native.SnapshotID) == 0 {
		return nil, malformed()
	}
	if *native.FilesystemID != filesystemID {
		return nil, cephFSObserveGuard("CephFS source client mounted another filesystem")
	}
	if string(native.SnapshotID) == "null" {
		return nil, nil
	}
	var id uint64
	if json.Unmarshal(native.SnapshotID, &id) != nil || id == 0 || id > cephFSObservationMaxSnapshotID {
		return nil, malformed()
	}
	return &Snapshot{ID: id, Name: name}, nil
}

func validSnapshotName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\x00\r\n")
}
