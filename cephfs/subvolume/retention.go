package subvolume

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

type frozenIdentity struct {
	path, createdAt, pool string
	snapID                uint64
}

type retention struct {
	snapshots map[string]frozenIdentity
	confirmed bool
	pending   *snapshotRecord
}

// RemoveRetainingSnapshots removes the live subvolume with --retain-snapshots.
// It needs a nonempty snapshot set, native v2 retention,
// snapshot getpath and Python libcephfs snap_info in the client image.
// The snapshot ID anchors identity across native birth timestamp changes.
// After a refused ordinary Remove, the original live identity must still match.
// A prior snapshot removal with a lost reply is confirmed if both snapshot
// lists across the verified transition show that the name is absent.
// Restore capacity before reconciling a failed removal on a full pool.
// Release grants and overrides first. Serialize external changes with this call
// and with later snapshot operations, since native removal selects by name.
//
// Dispatch invalidates live operations. Inspect with Info and SnapshotInfo.
// Existing confirmed Snapshot handles can still Clone and Remove. After
// retention, Remove verifies that the target is gone and all other owned
// snapshots keep their identities. It neither requires nor checks snapshots
// created outside the fixture. The retained source may disappear when the
// last owned snapshot is removed. Physical purging may still be pending.
//
// A retry first checks for retained state. After a refusal it can resend
// only if the original live incarnation and captured snapshots still match.
// An unreadable source requires native inspection or cluster cleanup.
//
//purpose:condition,lifetime
func (volume *Subvolume) RemoveRetainingSnapshots(ctx context.Context) error {
	fs, err := volume.filesystem()
	if err != nil {
		return err
	}
	ctx, id, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return err
	}
	defer done()
	v := volume.identity
	if err := v.allowRemoval(id); err != nil {
		return err
	}
	if v.retention != nil {
		if v.retention.confirmed {
			return nil
		}
		info, err := fs.Volumes().SubvolumeInfo(ctx, v.Name, v.Group)
		if err != nil {
			return err
		}
		if info.State == "snapshot-retained" {
			return v.confirmRetention(ctx, id)
		}
		if err := v.verifyLiveRetry(ctx, id); err != nil {
			return err
		}
	} else {
		if err := checkSnapshotSubvolume(ctx, fs, id, v); err != nil {
			return err
		}
		if err := requireSnapshotPath(ctx, fs.Cluster()); err != nil {
			return err
		}
		set, err := v.frozenSet(ctx)
		if err != nil {
			return err
		}
		if len(set) == 0 {
			return servicehook.Invalid(errors.New("snapshot retention requires at least one snapshot"))
		}
		if err := checkSnapshotSubvolume(ctx, fs, id, v); err != nil {
			return err
		}
		v.retention = &retention{snapshots: set}
		v.Removed = true
	}
	args := fsbase.AppendGroup([]string{"fs", "subvolume", "rm", fs.Name(), v.Name}, v.Group)
	_, commandErr := fs.Cluster().Ceph(ctx, append(args, "--retain-snapshots")...)
	return errors.Join(commandErr, v.confirmRetention(ctx, id))
}

// Dispatch fences ordinary live operations. Only this retry path may
// recheck the original live identity after the fence has been raised.
func (v *volumeRecord) verifyLiveRetry(ctx context.Context, id int64) error {
	set, err := v.frozenSet(ctx)
	if err != nil {
		return err
	}
	if !maps.Equal(set, v.retention.snapshots) {
		return servicehook.Invalid(errors.New("snapshot identities changed before retention retry"))
	}
	info, err := v.Core.Volumes().SubvolumeInfo(ctx, v.Name, v.Group)
	if err != nil {
		return err
	}
	if info.State != "complete" || (info.Type != "subvolume" && info.Type != "clone") {
		return servicehook.Invalid(errors.New("original live source unavailable for retention retry"))
	}
	return v.CheckIdentity(id, info.Path, info.CreatedAt)
}

func (v *volumeRecord) confirmRetention(ctx context.Context, id int64) error {
	if err := v.checkRetained(ctx, id); err != nil {
		return err
	}
	set, err := v.frozenSet(ctx)
	if err != nil {
		return err
	}
	if !maps.Equal(set, v.retention.snapshots) {
		return errors.New("retained snapshot identities changed during removal")
	}
	// A lost ordinary removal reply can be reconciled once both complete
	// lists agree on absence across the verified transition.
	for name, owned := range v.ownedSnapshots {
		if _, present := set[name]; !present && owned.removalAttempted {
			owned.removed = true
		}
	}
	// Check every snapshot across the transition, but keep obligations
	// only for confirmed handles. Callers may later delete their own snapshots.
	for name, saved := range set {
		owned := v.ownedSnapshots[name]
		if owned == nil || owned.removed || owned.path != saved.path || owned.createdAt != saved.createdAt || owned.dataPool != saved.pool {
			delete(set, name)
		}
	}
	v.retention.snapshots = set
	v.retention.confirmed = true
	return nil
}

func (v *volumeRecord) frozenSet(ctx context.Context) (map[string]frozenIdentity, error) {
	commands := v.Core.Volumes()
	names, err := snapshotNames(ctx, commands, v)
	if err != nil {
		return nil, err
	}
	set := make(map[string]frozenIdentity, len(names))
	for _, name := range names {
		if v.retention != nil && v.retention.confirmed {
			if _, owned := v.retention.snapshots[name]; !owned {
				continue
			}
		}
		if err := validateName(name, false); err != nil {
			return nil, err
		}
		info, err := snapshotInfo(ctx, commands, v.Name, v.Group, name)
		if err != nil {
			return nil, err
		}
		identity, err := v.frozenIdentity(ctx, info)
		if err != nil {
			return nil, err
		}
		set[name] = identity
	}
	return set, nil
}

// Read the native path field directly. The general Info decoder intentionally
// discards live-only fields on retained descriptors.
func (v *volumeRecord) checkRetained(ctx context.Context, id int64) error {
	if id != v.FilesystemID {
		return servicehook.Invalid(errors.New("retained filesystem replaced"))
	}
	args := fsbase.AppendGroup([]string{"fs", "subvolume", "info", v.Core.Name(), v.Name}, v.Group)
	data, err := v.Core.Cluster().Ceph(ctx, append(args, "--format", "json")...)
	if err != nil {
		return err
	}
	var info struct{ State, Type, Path string }
	if json.Unmarshal(data, &info) != nil || info.State != "snapshot-retained" || (info.Type != "subvolume" && info.Type != "clone") || info.Path != "" {
		return errors.New("expected a retained descriptor without a live path")
	}
	return nil
}

func (s *snapshotRecord) checkSource(ctx context.Context, id int64) error {
	v := s.subvolume
	if v.retention == nil {
		return checkSnapshotSubvolume(ctx, v.Core, id, v)
	}
	if v.retention.pending != nil {
		return servicehook.Invalid(errors.New("reconcile the outstanding retained snapshot removal first"))
	}
	saved := v.retention.snapshots[s.name]
	if !v.retention.confirmed || v.ownedSnapshots[s.name] != s || saved.path != s.path || saved.createdAt != s.createdAt || saved.pool != s.dataPool {
		return servicehook.Invalid(errors.New("snapshot identity not confirmed through retention"))
	}
	return v.checkRetained(ctx, id)
}

func (s *snapshotRecord) removeRetained(ctx context.Context, id int64) error {
	if s.removed {
		return nil
	}
	v := s.subvolume
	if v.retention.pending == s {
		return s.reconcileRetained(ctx, id)
	}
	info, err := checkSnapshotIdentity(ctx, v.Core, id, s)
	if err != nil {
		return err
	}
	if info.HasPendingClones || info.OrphanClonesCount > 0 {
		return servicehook.Invalid(errors.New("retained snapshot has pending or orphan clones"))
	}
	args := fsbase.AppendGroup([]string{"fs", "subvolume", "snapshot", "rm", v.Core.Name(), v.Name, s.name}, v.Group)
	v.retention.pending = s
	_, err = v.Core.Cluster().Ceph(ctx, args...)
	return errors.Join(err, s.reconcileRetained(ctx, id))
}

func (s *snapshotRecord) reconcileRetained(ctx context.Context, id int64) error {
	v := s.subvolume
	if v.FilesystemID != id {
		return servicehook.Invalid(errors.New("retained filesystem replaced"))
	}
	names, err := v.Core.Volumes().SubvolumeNames(ctx, v.Group)
	if err != nil {
		return err
	}
	remaining := maps.Clone(v.retention.snapshots)
	delete(remaining, s.name)
	if slices.Contains(names, v.Name) {
		if err := v.checkRetained(ctx, id); err != nil {
			return err
		}
		set, err := v.frozenSet(ctx)
		if err != nil {
			return err
		}
		if maps.Equal(set, v.retention.snapshots) {
			// A refusal without effect leaves every original identity intact.
			// Release the fence so a fresh call can repeat all dependency checks.
			v.retention.pending = nil
			return errors.New("retained snapshot remains present after removal")
		}
		if !maps.Equal(set, remaining) {
			return errors.New("retained snapshot removal or surviving identities unconfirmed")
		}
	} else if len(remaining) > 0 {
		return errors.New("retained source disappeared with other snapshots outstanding")
	}
	v.retention.pending = nil
	v.retention.snapshots = remaining
	s.removed = true
	return nil
}

// The MGR creation timestamp can change by microseconds when the live
// incarnation goes away. Bind the original timestamp to the native snapshot
// ID before removal, then require that ID on every retained read.
func (v *volumeRecord) frozenIdentity(ctx context.Context, info *SnapshotMetadata) (frozenIdentity, error) {
	root := path.Dir(info.Path)
	if path.Base(root) != info.Name || path.Dir(root) != path.Join(path.Dir(v.Path), ".snap") {
		return frozenIdentity{}, errors.New("unexpected snapshot root")
	}
	client, err := v.Core.Cluster().ClientContainer(ctx)
	if err != nil {
		return frozenIdentity{}, err
	}
	data, err := servicehook.Command(ctx, client, "python3", "-c", snapshotIDScript, v.Core.Name(), root)
	if err != nil {
		return frozenIdentity{}, err
	}
	var id uint64
	if json.Unmarshal(data, &id) != nil || id == 0 {
		return frozenIdentity{}, errors.New("missing native snapshot ID")
	}
	birth := info.CreatedAt
	if v.retention != nil {
		birth = v.retention.snapshots[info.Name].createdAt
	}
	return frozenIdentity{info.Path, birth, info.DataPool, id}, nil
}

var snapshotIDScript = fsbase.LibCephFSScript(`print(fs.snap_info(args[0])['id'])`)
