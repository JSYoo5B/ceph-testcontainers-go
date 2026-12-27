package cephfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
)

// volumeInfoUnsupported returns the ErrUnsupported refusal when failure is the
// CLI's EINVAL for an unknown command and the active MGR does not list fs
// volume info. Otherwise, and when the list cannot be read, it returns nil and
// failure stands.
func volumeInfoUnsupported(ctx context.Context, cluster *ceph.Container, failure error) error {
	var native *ceph.NativeFailure
	if !errors.As(failure, &native) || native.Errno != "EINVAL" {
		return nil
	}
	if listed, err := mgrcommand.ListedNow(ctx, cluster, "fs", "volume", "info"); err != nil || listed {
		return nil
	}
	unsupported := &ceph.OperationError{Kind: ceph.ErrUnsupported, Op: "read pending subvolume deletions", Target: "active MGR",
		Capability: "fs volume info", Err: errors.New("active MGR does not list fs volume info")}
	var reply struct {
		Version string `json:"version"`
	}
	if data, err := cluster.Ceph(ctx, "tell", "mgr", "version"); err == nil && json.Unmarshal(data, &reply) == nil {
		unsupported.Version = reply.Version
	}
	return unsupported
}

// PendingSubvolumeDeletions reads the filesystem-wide number of trash entries
// awaiting asynchronous deletion by the MGR volumes module. It checks the
// filesystem ID before and after one volume info request. It neither enables
// the module nor waits for deletion. An unavailable count (including an
// omitted field before the first subvolume exists) returns an error.
//
// Quincy has the native fs volume info command from 17.2.4 on. An active MGR
// without it, such as one of an earlier patch, returns ceph.ErrUnsupported.
//
// The count cannot identify an individual subvolume. Zero does not establish
// that MDS purge work has finished or that space has been reclaimed.
//
//purpose:observation
func (fs *Filesystem) PendingSubvolumeDeletions(ctx context.Context) (uint64, error) {
	core := fs.base()
	ctx, id, done, err := core.AdmitOwned(ctx)
	if err != nil {
		return 0, err
	}
	defer done()
	v := core.Volumes()
	// Volume info is addressed by name and carries no FSMap ID.
	check := func() error {
		var m struct {
			Name string `json:"fs_name"`
		}
		if err := v.ReadMDSMap(ctx, id, "pending subvolume deletions", &m); err != nil {
			return err
		}
		if m.Name != v.Name() {
			return fmt.Errorf("CephFS volume name %q, want %q", m.Name, v.Name())
		}
		return nil
	}
	if err := check(); err != nil {
		return 0, err
	}
	data, err := v.Cluster().Ceph(ctx, "fs", "volume", "info", v.Name(), "--format", "json")
	if err != nil {
		if unsupported := volumeInfoUnsupported(ctx, v.Cluster(), err); unsupported != nil {
			return 0, unsupported
		}
		return 0, fmt.Errorf("read CephFS volume info for %q: %w", v.Name(), err)
	}
	var info struct {
		Pending *uint64 `json:"pending_subvolume_deletions"`
	}
	if err := json.Unmarshal(data, &info); err != nil {
		return 0, fmt.Errorf("decode CephFS volume info: %w", err)
	}
	if info.Pending == nil {
		return 0, errors.New("CephFS volume info lacks pending_subvolume_deletions")
	}
	if err := check(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return *info.Pending, nil
}
