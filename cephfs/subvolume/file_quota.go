package subvolume

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// FileQuotaOverrideHandle holds one subvolume root's previous max_files
// setting. Copies share restoration state. Keep a non-nil handle even if
// application failed, since the native write may have taken effect.
type FileQuotaOverrideHandle struct{ state *fileQuotaState }

type fileQuotaState struct {
	volume    *volumeRecord
	prior     quotaSample
	limit     int64
	restored  bool
	displaced error
	pending   *ceph.NativeCommandUnstoppedError
}

type quotaSample struct {
	Inode   uint64
	Present bool
	Value   int64
}

// OverrideFileQuota sets a positive recursive entry limit on the live
// subvolume root using Python libcephfs in the client image. It reads back
// ceph.quota.max_files without changing max_bytes. Directory accounting
// and client enforcement may lag. Restore before removal or another override.
// Serialize external edits with application and restoration. The native
// read and write are separate and cannot detect same-value outside changes.
//
//purpose:condition
func (volume *Subvolume) OverrideFileQuota(ctx context.Context, limit int64) (*FileQuotaOverrideHandle, error) {
	fs, err := volume.filesystem()
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, servicehook.Invalid(errors.New("file quota must be positive"))
	}
	ctx, id, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return nil, err
	}
	defer done()
	v := volume.identity
	if v.fileQuota != nil {
		return nil, servicehook.Invalid(errors.New("restore the existing file quota first"))
	}
	prior, err := v.readQuota(ctx, id)
	if err != nil {
		return nil, err
	}
	state := &fileQuotaState{volume: v, prior: prior, limit: limit}
	v.fileQuota = state
	handle := &FileQuotaOverrideHandle{state: state}
	if prior.Value == limit {
		return handle, nil
	}
	return handle, state.writeQuota(ctx, id, prior, limit)
}

// Restore returns max_files to its prior value on the same owned directory.
// An absent virtual attribute is restored with zero, which Ceph can report
// as absent or zero depending on the byte quota. A different outside limit
// is preserved and releases the override with ErrInvalidRequest. Retry other
// errors with a fresh context to reconcile a possibly lost native reply.
//
//purpose:condition,lifetime
func (h *FileQuotaOverrideHandle) Restore(ctx context.Context) error {
	if h == nil || h.state == nil {
		return servicehook.Invalid(errors.New("file quota override unavailable"))
	}
	s := h.state
	v := s.volume
	var finished bool
	var result error
	if err := v.Core.WithSetupGate(ctx, func() { finished, result = s.restored, s.displaced }); err != nil {
		return err
	}
	if finished || result != nil {
		return result
	}
	ctx, id, done, err := volbase.Begin(ctx, v.Core)
	if err != nil {
		return err
	}
	defer done()
	if s.restored || s.displaced != nil {
		return s.displaced
	}
	if v.fileQuota != s {
		return servicehook.Invalid(errors.New("untracked file quota override"))
	}
	if s.pending != nil {
		if err := s.pending.Stop(ctx); err != nil {
			return err
		}
		s.pending = nil
	}
	current, err := v.readQuota(ctx, id)
	if err != nil {
		return err
	}
	if current.Inode != s.prior.Inode {
		return servicehook.Invalid(errors.New("file quota directory replaced"))
	}
	if current.Value != s.prior.Value {
		if current.Value != s.limit {
			s.displaced = servicehook.Invalid(errors.New("file quota changed outside override"))
			v.fileQuota = nil
			return s.displaced
		}
		if err := s.writeQuota(ctx, id, current, s.prior.Value); err != nil {
			return err
		}
	}
	v.fileQuota = nil
	s.restored = true
	return nil
}

func (s *fileQuotaState) writeQuota(ctx context.Context, id int64, expected quotaSample, value int64) error {
	v := s.volume
	client, err := v.Core.Cluster().ClientContainer(ctx)
	if err != nil {
		return err
	}
	_, err = servicehook.RunOwnedRoleCommand(ctx, v.Core.Cluster(), client, "set CephFS file quota", 35, 4096, "python3", "-c", fileQuotaScript, v.Core.Name(), v.Path, strconv.FormatUint(expected.Inode, 10), strconv.FormatBool(expected.Present), strconv.FormatInt(expected.Value, 10), strconv.FormatInt(value, 10))
	if err != nil {
		errors.As(err, &s.pending)
		return err
	}
	got, err := v.readQuota(ctx, id)
	if err != nil {
		return err
	}
	if got.Inode != expected.Inode || got.Value != value {
		return errors.New("file quota inode or readback differs")
	}
	return nil
}

func (v *volumeRecord) readQuota(ctx context.Context, id int64) (quotaSample, error) {
	if err := checkSnapshotSubvolume(ctx, v.Core, id, v); err != nil {
		return quotaSample{}, err
	}
	client, err := v.Core.Cluster().ClientContainer(ctx)
	if err != nil {
		return quotaSample{}, err
	}
	data, err := servicehook.Command(ctx, client, "python3", "-c", fileQuotaScript, v.Core.Name(), v.Path)
	if err != nil {
		return quotaSample{}, err
	}
	return decodeQuota(data)
}

func decodeQuota(data []byte) (quotaSample, error) {
	var sample struct {
		Inode   uint64
		Present *bool
		Value   *int64
	}
	if json.Unmarshal(data, &sample) != nil || sample.Inode == 0 || sample.Present == nil || sample.Value == nil || *sample.Value < 0 || (!*sample.Present && *sample.Value != 0) {
		return quotaSample{}, errors.New("incomplete or inconsistent file quota evidence")
	}
	return quotaSample{sample.Inode, *sample.Present, *sample.Value}, nil
}

var fileQuotaScript = fsbase.LibCephFSScript(`import errno, json, stat
root = args[0]
status = fs.statx(root, cephfs.CEPH_STATX_INO | cephfs.CEPH_STATX_MODE, cephfs.AT_SYMLINK_NOFOLLOW)
if not stat.S_ISDIR(status['mode']):
    raise ValueError('quota root is not a directory')
field = "ceph.quota.max_files"
try:
    value, present = int(fs.getxattr(root, field)), True
except cephfs.Error as error:
    if error.errno != errno.ENODATA:
        raise
    value, present = 0, False
if len(args) == 1:
    print(json.dumps(dict(inode=status['ino'], present=present, value=value)))
else:
    inode, exists, expected, requested = args[1:]
    if (status['ino'], present, value) != (int(inode), json.loads(exists), int(expected)):
        raise ValueError('file quota or root changed before write')
    fs.setxattr(root, field, requested.encode(), 0)
`)
