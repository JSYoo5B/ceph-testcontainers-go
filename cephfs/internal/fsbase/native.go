package fsbase

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// NativeIdentity is the native identity of a filesystem captured at creation:
// its FSMap ID, its metadata and default data pool IDs, and the additional
// pool attachments its descriptor recorded. Attachments is read and written
// with the setup gate held.
type NativeIdentity struct {
	ID, MetadataPool, DefaultPool int64
	Attachments                   map[string]*PoolAttachment
}

// PoolAttachment is the record of one additional data pool attachment. Every
// copy of a data pool handle shares it. Used is sticky: a subvolume, group or
// clone whose creation was dispatched with this pool, even if its reply was
// lost, keeps it set. Preflight refusals leave it unchanged.
type PoolAttachment struct {
	Name                                       string
	ID                                         int64
	Confirmed, Used, Removed, RemovalAttempted bool
}

// FSMap is the decoded native global MDS map (ceph fs dump). Epoch is the
// FSMap epoch and MDSMap.Epoch the epoch of one filesystem's MDSMap in it.
type FSMap struct {
	Epoch        uint64 `json:"epoch"`
	FeatureFlags struct {
		EnableMultiple bool `json:"enable_multiple"`
	} `json:"feature_flags"`
	Standbys    []MDSInfo         `json:"standbys"`
	Filesystems []filesystemEntry `json:"filesystems"`
}
type filesystemEntry struct {
	ID     int64 `json:"id"`
	MDSMap struct {
		Epoch        uint64             `json:"epoch"`
		Name         string             `json:"fs_name"`
		MaxMDS       int                `json:"max_mds"`
		Info         map[string]MDSInfo `json:"info"`
		MetadataPool int64              `json:"metadata_pool"`
		DataPools    []int64            `json:"data_pools"`
	} `json:"mdsmap"`
}

// DecodeFSMap projects the common mdsmap.DecodeGlobal result into the
// filesystem setup view.
func DecodeFSMap(data []byte) (FSMap, error) {
	native, err := mdsmap.DecodeGlobal(data)
	if err != nil {
		return FSMap{}, err
	}
	var fsmap FSMap
	fsmap.Epoch = native.Epoch
	fsmap.FeatureFlags = native.FeatureFlags
	fsmap.Standbys = make([]MDSInfo, 0, len(*native.Standbys))
	for _, row := range *native.Standbys {
		fsmap.Standbys = append(fsmap.Standbys, daemonInfo(row))
	}
	fsmap.Filesystems = make([]filesystemEntry, 0, len(*native.Filesystems))
	for _, entry := range *native.Filesystems {
		var fs filesystemEntry
		fs.ID = fieldValue(entry.ID)
		if m := entry.Map; m != nil {
			fs.MDSMap.Epoch = m.Epoch
			fs.MDSMap.Name = fieldValue(m.Name)
			fs.MDSMap.MaxMDS = fieldValue(m.Max)
			fs.MDSMap.MetadataPool = fieldValue(m.Metadata)
			fs.MDSMap.DataPools = fieldValue(m.Data)
			if m.Info != nil {
				fs.MDSMap.Info = make(map[string]MDSInfo)
				for key, row := range *m.Info {
					fs.MDSMap.Info[key] = daemonInfo(row)
				}
			}
		}
		fsmap.Filesystems = append(fsmap.Filesystems, fs)
	}
	return fsmap, nil
}

// HasDaemon reports whether a standby or a daemon of any filesystem of m is
// named name (when name is not empty) or has the GID gid (when gid is not
// zero).
func (m FSMap) HasDaemon(name string, gid uint64) bool {
	match := func(info MDSInfo) bool {
		return name != "" && info.Name == name || gid != 0 && info.GID == gid
	}
	if slices.ContainsFunc(m.Standbys, match) {
		return true
	}
	for _, filesystem := range m.Filesystems {
		for _, info := range filesystem.MDSMap.Info {
			if match(info) {
				return true
			}
		}
	}
	return false
}

// MDSInfo is one daemon entry of the FSMap. Owned is not a native field; the
// status reader sets it.
type MDSInfo struct {
	Name      string `json:"name"`
	Rank      int    `json:"rank"`
	GID       uint64 `json:"gid"`
	State     string `json:"state"`
	Owned     bool   `json:"owned"`
	JoinFSCID int64  `json:"join_fscid"`
	// Laggy reports that the MON marked the daemon laggy after it missed its
	// beacons. It is decoded from laggy_since, which the MON lists only then.
	Laggy bool `json:"-"`
}

// NativePools is one native pool identity read: the FSMap it came from, the
// filesystem's FSMap ID, metadata pool and data pools, and the cluster's pools.
type NativePools struct {
	Map              FSMap
	ID, MetadataPool int64
	DataPools        []int64
	Pools            []ceph.PoolState
}

// CaptureNativePools records the native pool identity during filesystem
// creation, never on first use of a handle, so a failed setup descriptor
// cannot adopt a later filesystem. The caller holds the setup gate; the write
// takes the cluster mutex.
func (c *Core) CaptureNativePools(ctx context.Context) error {
	state, err := c.ReadNativePools(ctx)
	if err != nil {
		return err
	}
	if len(state.DataPools) == 0 {
		return errors.New("created filesystem has no default data pool")
	}
	metadata, err := state.PoolByID(state.MetadataPool)
	if err != nil {
		return err
	}
	data, err := state.PoolByID(state.DataPools[0])
	if err != nil {
		return err
	}
	if metadata.Name != c.metadataPool || data.Name != c.dataPool {
		return errors.New("created filesystem pool names do not match requested pools")
	}
	servicehook.Lock(c.cluster)
	c.native = &NativeIdentity{ID: state.ID, MetadataPool: metadata.ID, DefaultPool: data.ID,
		Attachments: make(map[string]*PoolAttachment)}
	servicehook.Unlock(c.cluster)
	return nil
}

// ReadNativePools reads the filesystem's FSMap entry and the cluster's pools.
// Once the native identity is captured it refuses a filesystem or an original
// pool that was replaced or renamed. A successful read that shows the owned
// filesystem absent, replaced or renamed is an IdentityChanged error.
func (c *Core) ReadNativePools(ctx context.Context) (*NativePools, error) {
	data, err := c.cluster.Ceph(ctx, "fs", "dump", "--format", "json")
	if err != nil {
		return nil, err
	}
	fsmap, err := DecodeFSMap(data)
	if err != nil {
		return nil, errors.New("decode filesystem pool map")
	}
	var result *NativePools
	for _, native := range fsmap.Filesystems {
		if native.MDSMap.Name != c.name {
			continue
		}
		if result != nil || native.ID < 0 || native.MDSMap.MetadataPool < 0 || len(native.MDSMap.DataPools) == 0 {
			return nil, errors.New("incomplete or duplicate native filesystem pool map")
		}
		result = &NativePools{Map: fsmap, ID: native.ID, MetadataPool: native.MDSMap.MetadataPool,
			DataPools: slices.Clone(native.MDSMap.DataPools)}
	}
	if result == nil {
		return nil, identityError("owned filesystem is absent from FSMap")
	}
	result.Pools, err = servicehook.PoolStates(ctx, c.cluster)
	if err != nil {
		return nil, err
	}
	if identity := c.native; identity != nil {
		if result.ID != identity.ID || result.MetadataPool != identity.MetadataPool || result.DataPools[0] != identity.DefaultPool {
			return nil, identityError("filesystem or its original pools were replaced; refusing operation")
		}
		for _, original := range []struct {
			id   int64
			name string
		}{
			{identity.MetadataPool, c.metadataPool}, {identity.DefaultPool, c.dataPool},
		} {
			pool, err := result.PoolByID(original.id)
			if err != nil || pool.Name != original.name {
				return nil, identityError("original filesystem pool was replaced or renamed")
			}
		}
	}
	return result, nil
}

// identityError is a successful native read that shows the owned filesystem
// or one of its original pools absent, replaced or renamed. A later read
// cannot undo it.
type identityError string

func (e identityError) Is(target error) bool { return target == ceph.ErrInvalidRequest }
func (e identityError) Error() string        { return string(e) }

// IdentityRefusal returns an IdentityChanged error with message, for an
// admission that refuses a filesystem no later admission can accept.
func IdentityRefusal(message string) error { return identityError(message) }

// IdentityChanged reports an error that a successful read or admission
// produced because the owned filesystem is no longer registered, or it or an
// original pool is absent, replaced or renamed, rather than a failed query. A
// watch ends on it instead of reporting a gap.
func IdentityChanged(err error) bool {
	var e identityError
	return errors.As(err, &e)
}

// PoolByID returns the pool with the native ID id.
func (state *NativePools) PoolByID(id int64) (ceph.PoolState, error) {
	for _, pool := range state.Pools {
		if pool.ID == id {
			return pool, nil
		}
	}
	return ceph.PoolState{}, fmt.Errorf("native pool ID %d is absent", id)
}

// PoolByName returns the pool named name.
func (state *NativePools) PoolByName(name string) (ceph.PoolState, error) {
	for _, pool := range state.Pools {
		if pool.Name == name {
			return pool, nil
		}
	}
	return ceph.PoolState{}, fmt.Errorf("native pool %q is absent", name)
}

// CheckSubvolumeDataPool refuses a data pool name that is not currently
// registered to this filesystem and marks a recorded attachment used. It runs
// immediately before dispatch, after preflight, while the setup gate is held.
// Selection is sticky even after a partial native create, so removal never
// assumes unknown partial resources are safe.
func (c *Core) CheckSubvolumeDataPool(ctx context.Context, name string) error {
	if c.native == nil {
		return errors.New("filesystem has no confirmed creation identity")
	}
	state, err := c.ReadNativePools(ctx)
	if err != nil {
		return err
	}
	if name == "" {
		return nil
	}
	pool, err := state.PoolByName(name)
	if err != nil {
		return servicehook.Invalid(err)
	}
	if !slices.Contains(state.DataPools, pool.ID) {
		return servicehook.Invalid(errors.New("selected pool is not currently registered to this filesystem"))
	}
	if identity := c.native.Attachments[name]; identity != nil && identity.ID == pool.ID {
		identity.Used = true
	}
	return nil
}

// CheckSubvolumeCreationPool is CheckSubvolumeDataPool for a subvolume
// creation: a named group's layout can select an additional pool even when
// callers omit DataPool. Record that selection before the native create,
// including unknown-success failures, so later group removal cannot erase its
// history.
func (c *Core) CheckSubvolumeCreationPool(ctx context.Context, name, group string) error {
	if name == "" && group != "" && c.native != nil {
		info, err := c.Volumes().SubvolumeGroupInfo(ctx, group)
		if err != nil {
			return err
		}
		name = info.DataPool
	}
	return c.CheckSubvolumeDataPool(ctx, name)
}

// ValidateExistingPool refuses a name that cannot be an existing native pool,
// before any command runs. Data-pool attachment and the subvolume layout
// selections share it; membership is checked later against the native pools.
func ValidateExistingPool(name string) error {
	if !naming.ExistingPool.MatchString(name) {
		return servicehook.Invalid(errors.New("invalid native pool name"))
	}
	return nil
}

func fieldValue[T any](v *T) (zero T) {
	if v != nil {
		return *v
	}
	return zero
}

func daemonInfo(row mdsmap.Row) MDSInfo {
	return MDSInfo{Name: fieldValue(row.Name), Rank: fieldValue(row.Rank), GID: fieldValue(row.GID), State: fieldValue(row.State), JoinFSCID: fieldValue(row.Join), Laggy: len(row.Laggy) != 0}
}
