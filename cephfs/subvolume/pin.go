package subvolume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// PinType selects one native directory policy. Policies can coexist;
// ancestry and Ceph's native precedence determine actual subtree placement.
type PinType string

const (
	// PinExport pins the directory to one active rank held by an owned MDS;
	// the value -1 removes the local pin.
	PinExport PinType = "export"
	// PinDistributed spreads the immediate children across ranks; the value
	// is 0 or 1.
	PinDistributed PinType = "distributed"
	// PinRandom pins descendants to a random rank with a probability in
	// [0, 1], further capped by mds_export_ephemeral_random_max.
	PinRandom PinType = "random"
)

// PinSetting changes one policy field. Export accepts an integer owned
// active rank, or -1 to remove the local pin. Distributed accepts 0 or 1.
// Random accepts a probability in [0,1], additionally capped by the MDS's
// mds_export_ephemeral_random_max. Ephemeral feature configuration is caller-
// controlled; setting a policy does not prove its runtime effect.
type PinSetting struct {
	Type  PinType
	Value float64
}

// PinPolicy reports the local virtual xattrs on the directory targeted by
// the native volumes pin command. For subvolumes, Path is the base directory,
// one level above the UUID data directory returned by Info. ExportRank
// -1, Distributed false and RandomProbability 0 are native virtual defaults.
// These local values do not report inherited policy or actual MDS authority.
// RandomProbability has the precision of native virtual-xattr text.
type PinPolicy struct {
	Path              string
	Inode             uint64
	ExportRank        int
	Distributed       bool
	RandomProbability float64
}

// PinOverrideHandle manages restoration of one confirmed owned resource's
// policy field, retaining prior state and possibly uncertain application. Copies share restoration state. Retain a non-nil result even
// on error: cancellation or a lost reply can leave native state changed.
// Explicit Restore returns that field to its prior canonical virtual value;
// other fields, directories and data are preserved. It refuses a different
// current field or native resource identity. Same-value outside edits and
// changes below native text precision cannot be distinguished; do not race
// external pin edits or delete/recreate the directory while the handle is used.
type PinOverrideHandle struct {
	filesystem *fsbase.Core
	target     pinTarget
	setting    PinSetting
	state      *pinOverrideState
}

type pinTarget struct {
	identity *volumeRecord
	group    bool
}

type pinOverrideState struct {
	path              string
	inode             uint64
	previous, applied float64
	restored          bool
	displaced         error
}

// PinPolicy reads all three local fields on an owned subvolume's base
// directory through libcephfs inside the client container (ClientContainer). No
// host mount or Go native dependency is required; the client image must supply
// Python libcephfs.
//
//purpose:observation
func (volume *Subvolume) PinPolicy(ctx context.Context) (*PinPolicy, error) {
	fs, err := volume.filesystem()
	if err != nil {
		return nil, err
	}
	return readOwnedPinPolicy(ctx, fs, pinTarget{identity: volume.identity})
}

// PinPolicy reads an owned group's local directory policies.
//
//purpose:observation
func (group *Group) PinPolicy(ctx context.Context) (*PinPolicy, error) {
	fs, err := group.filesystem()
	if err != nil {
		return nil, err
	}
	return readOwnedPinPolicy(ctx, fs, pinTarget{identity: group.identity, group: true})
}

// OverridePin changes one local field using Ceph's volumes command.
// The native subvolume data path is left intact. Overlapping handles for the
// same target/field are rejected; independent fields may be changed separately.
//
//purpose:condition
func (volume *Subvolume) OverridePin(ctx context.Context, setting PinSetting) (*PinOverrideHandle, error) {
	fs, err := volume.filesystem()
	if err != nil {
		return nil, err
	}
	return overridePin(ctx, fs, pinTarget{identity: volume.identity}, setting)
}

// OverridePin changes one owned group's local policy field.
//
//purpose:condition
func (group *Group) OverridePin(ctx context.Context, setting PinSetting) (*PinOverrideHandle, error) {
	fs, err := group.filesystem()
	if err != nil {
		return nil, err
	}
	return overridePin(ctx, fs, pinTarget{identity: group.identity, group: true}, setting)
}

func readOwnedPinPolicy(ctx context.Context, fs *fsbase.Core, target pinTarget) (*PinPolicy, error) {
	if err := validateVolumeHandle(fs, target.identity); err != nil {
		return nil, err
	}
	ctx, fsID, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return nil, err
	}
	defer done()
	base, err := checkPinTarget(ctx, fs, fsID, target)
	if err != nil {
		return nil, err
	}
	policy, err := readPinPolicy(ctx, fs.Volumes(), base)
	if err != nil {
		return nil, err
	}
	_, err = checkPinTarget(ctx, fs, fsID, target)
	return policy, err
}

func overridePin(ctx context.Context, fs *fsbase.Core, target pinTarget, setting PinSetting) (*PinOverrideHandle, error) {
	if err := validatePinSetting(setting); err != nil {
		return nil, err
	}
	if err := validateVolumeHandle(fs, target.identity); err != nil {
		return nil, err
	}
	ctx, fsID, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return nil, err
	}
	defer done()
	base, err := checkPinTarget(ctx, fs, fsID, target)
	if err != nil {
		return nil, err
	}
	key := base + "\x00" + string(setting.Type)
	pins := pinOverridesOf(fs)
	if pins.tracked(key) != nil {
		return nil, servicehook.Invalid(errors.New("restore the existing directory pin override for this field first"))
	}
	prior, err := readPinPolicy(ctx, fs.Volumes(), base)
	if err != nil {
		return nil, err
	}
	if setting.Type == PinExport && setting.Value >= 0 {
		status, err := fs.ActiveRanks(ctx)
		if err != nil {
			return nil, err
		}
		if status.FilesystemID != fsID || int(setting.Value) >= status.MaxMDS {
			return nil, servicehook.Invalid(errors.New("export pin rank is outside the current filesystem topology"))
		}
		owned := false
		for _, active := range status.Active {
			owned = owned || active.Rank == int(setting.Value) && active.Owned && active.State == "up:active"
		}
		if !owned {
			return nil, servicehook.Invalid(errors.New("export pin requires a currently active MDS rank owned by this filesystem"))
		}
	}
	change := &PinOverrideHandle{filesystem: fs, target: target, setting: setting, state: &pinOverrideState{
		path: base, inode: prior.Inode, previous: pinValue(prior, setting.Type), applied: canonicalPinValue(setting),
	}}
	pins.track(key, change)
	if change.state.previous == change.state.applied {
		return change, nil
	}
	_, setErr := pinCommand(ctx, fs.Volumes(), target, setting.Type, setting.Value)
	readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), fsbase.ReadbackTimeout)
	defer stop()
	current, readErr := readAndCheckPinTarget(readCtx, fs, fsID, target, base, prior.Inode)
	if readErr == nil && pinValue(current, setting.Type) != change.state.applied {
		readErr = errors.New("directory pin readback differs from requested policy; inspect native state before restoration")
	}
	return change, errors.Join(setErr, readErr)
}

// Restore confirms the same owned directory/inode and returns only this field
// to its previous canonical native value. It is idempotent across handle copies;
// after an uncertain reply, retry with a fresh context to reconcile readback.
// A confirmed outside value is preserved. Restore returns ErrInvalidRequest,
// releases the field, and every copy of the handle retains that refusal.
//
//purpose:condition,lifetime
func (change *PinOverrideHandle) Restore(ctx context.Context) error {
	if change == nil || change.filesystem == nil || change.filesystem.Cluster() == nil || change.state == nil {
		return servicehook.Invalid(errors.New("CephFS pin override is unavailable"))
	}
	fs := change.filesystem
	var restored bool
	var displaced error
	if err := fs.WithSetupGate(ctx, func() { restored, displaced = change.state.restored, change.state.displaced }); err != nil {
		return err
	}
	if restored || displaced != nil {
		return displaced
	}
	ctx, fsID, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return err
	}
	defer done()
	if change.state.restored || change.state.displaced != nil {
		return change.state.displaced
	}
	key := change.state.path + "\x00" + string(change.setting.Type)
	pins := pinOverridesOf(fs)
	if tracked := pins.tracked(key); tracked == nil || tracked.state != change.state {
		return servicehook.Invalid(errors.New("directory pin override is not tracked by this filesystem"))
	}
	current, err := readAndCheckPinTarget(ctx, fs, fsID, change.target, change.state.path, change.state.inode)
	if err != nil {
		return err
	}
	value := pinValue(current, change.setting.Type)
	if value == change.state.previous {
		change.state.restored = true
		pins.forget(key)
		return nil
	}
	if value != change.state.applied {
		return change.releaseDisplaced(pins, key)
	}
	if _, err := pinCommand(ctx, fs.Volumes(), change.target, change.setting.Type, change.state.previous); err != nil {
		return err
	}
	current, err = readAndCheckPinTarget(ctx, fs, fsID, change.target, change.state.path, change.state.inode)
	if err != nil {
		return err
	}
	value = pinValue(current, change.setting.Type)
	if value != change.state.previous && value != change.state.applied {
		return change.releaseDisplaced(pins, key)
	}
	if value != change.state.previous {
		return errors.New("directory pin restoration readback differs from prior policy")
	}
	change.state.restored = true
	pins.forget(key)
	return nil
}

func (change *PinOverrideHandle) releaseDisplaced(pins *pinOverrides, key string) error {
	change.state.displaced = servicehook.Invalid(fmt.Errorf("%s pin at %s changed outside this override; refusing restoration", change.setting.Type, change.state.path))
	pins.forget(key)
	return change.state.displaced
}

func validatePinSetting(setting PinSetting) error {
	if math.IsNaN(setting.Value) || math.IsInf(setting.Value, 0) {
		return servicehook.Invalid(errors.New("directory pin value must be finite"))
	}
	switch setting.Type {
	case PinExport:
		if setting.Value < -1 || setting.Value > math.MaxInt32 || setting.Value != math.Trunc(setting.Value) {
			return servicehook.Invalid(errors.New("export pin must be an integer rank or -1"))
		}
	case PinDistributed:
		if setting.Value != 0 && setting.Value != 1 {
			return servicehook.Invalid(errors.New("distributed pin must be 0 or 1"))
		}
	case PinRandom:
		if setting.Value < 0 || setting.Value > 1 {
			return servicehook.Invalid(errors.New("random pin probability must be between 0 and 1"))
		}
	default:
		return servicehook.Invalid(errors.New("directory pin type must be export, distributed or random"))
	}
	return nil
}

func canonicalPinValue(setting PinSetting) float64 {
	if setting.Type != PinRandom {
		return setting.Value
	}
	// Native MDS get-vxattr prints the probability with stream precision.
	value, _ := strconv.ParseFloat(strconv.FormatFloat(setting.Value, 'g', 6, 64), 64)
	return value
}

func pinValue(policy *PinPolicy, kind PinType) float64 {
	switch kind {
	case PinExport:
		return float64(policy.ExportRank)
	case PinDistributed:
		if policy.Distributed {
			return 1
		}
		return 0
	default:
		return policy.RandomProbability
	}
}

func checkPinTarget(ctx context.Context, fs *fsbase.Core, fsID int64, target pinTarget) (string, error) {
	if err := servicehook.LockTopology(ctx, fs.Cluster()); err != nil {
		return "", err
	}
	closed := servicehook.Closed(fs.Cluster())
	servicehook.Unlock(fs.Cluster())
	if closed {
		return "", servicehook.Invalid(errors.New("CephFS cluster is terminated"))
	}
	if err := validateVolumeHandle(fs, target.identity); err != nil || target.identity.Removed {
		return "", servicehook.Invalid(errors.New("directory pin target must remain a confirmed owned resource"))
	}
	state, err := fs.ReadNativePools(ctx)
	if err != nil {
		return "", err
	}
	if state.ID != fsID {
		return "", fsbase.IdentityRefusal("filesystem identity changed during directory pin operation")
	}
	identity := target.identity
	if target.group {
		info, err := fs.Volumes().SubvolumeGroupInfo(ctx, identity.Name)
		if err != nil {
			return "", err
		}
		return identity.Path, identity.CheckIdentity(fsID, info.Path, info.CreatedAt)
	}
	info, err := fs.Volumes().SubvolumeInfo(ctx, identity.Name, identity.Group)
	if err != nil {
		return "", err
	}
	if err := identity.CheckIdentity(fsID, info.Path, info.CreatedAt); err != nil {
		return "", err
	}
	base := path.Dir(identity.Path)
	if path.Base(base) != identity.Name {
		return "", errors.New("owned subvolume data path does not identify the native pin base directory")
	}
	return base, nil
}

func pinCommand(ctx context.Context, v fsbase.VolumeCommands, target pinTarget, kind PinType, value float64) ([]byte, error) {
	identity := target.identity
	args := []string{"fs", "subvolume", "pin", v.Name(), identity.Name, string(kind), strconv.FormatFloat(value, 'g', -1, 64)}
	if target.group {
		args[1] = "subvolumegroup"
	} else {
		args = fsbase.AppendGroup(args, identity.Group)
	}
	return v.Cluster().Ceph(ctx, args...)
}

func readAndCheckPinTarget(ctx context.Context, fs *fsbase.Core, fsID int64, target pinTarget, base string, inode uint64) (*PinPolicy, error) {
	currentBase, err := checkPinTarget(ctx, fs, fsID, target)
	if err != nil {
		return nil, err
	}
	if currentBase != base {
		return nil, servicehook.Invalid(errors.New("directory pin base path changed"))
	}
	policy, err := readPinPolicy(ctx, fs.Volumes(), base)
	if err != nil {
		return nil, err
	}
	if policy.Inode != inode {
		return nil, servicehook.Invalid(errors.New("directory pin inode was replaced; refusing mutation"))
	}
	_, err = checkPinTarget(ctx, fs, fsID, target)
	return policy, err
}

func readPinPolicy(ctx context.Context, v fsbase.VolumeCommands, base string) (*PinPolicy, error) {
	control, err := v.Cluster().ClientContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("select CephFS pin CLI container: %w", err)
	}
	data, err := servicehook.Command(ctx, control, "python3", "-c", pinReadScript, v.Name(), base)
	if err != nil {
		return nil, fmt.Errorf("read native CephFS directory pins: %w", err)
	}
	var raw struct {
		Path                        string `json:"path"`
		Inode                       uint64 `json:"inode"`
		Export, Distributed, Random *string
	}
	if json.Unmarshal(data, &raw) != nil || raw.Path != base || raw.Inode == 0 || raw.Export == nil || raw.Distributed == nil || raw.Random == nil {
		return nil, errors.New("decode native directory pin policy: incomplete path/inode/xattrs")
	}
	export, exportErr := strconv.Atoi(*raw.Export)
	distributed, distributedErr := strconv.Atoi(*raw.Distributed)
	random, randomErr := strconv.ParseFloat(*raw.Random, 64)
	if exportErr != nil || distributedErr != nil || randomErr != nil || export < -1 || (distributed != 0 && distributed != 1) || math.IsNaN(random) || math.IsInf(random, 0) || random < 0 || random > 1 {
		return nil, errors.New("decode native directory pin policy: invalid virtual values")
	}
	return &PinPolicy{Path: raw.Path, Inode: raw.Inode, ExportRank: export, Distributed: distributed == 1, RandomProbability: random}, nil
}

// pinReadScript prints the inode and the pin xattrs of the directory named
// by its second argument.
var pinReadScript = fsbase.LibCephFSScript(`import json, stat
base = args[0]
status = fs.statx(base, cephfs.CEPH_STATX_INO | cephfs.CEPH_STATX_MODE, cephfs.AT_SYMLINK_NOFOLLOW)
if not stat.S_ISDIR(status['mode']): raise ValueError('pin target is not a directory')
result = {'path':base, 'inode':status['ino']}
for field, xattr in [('export', 'ceph.dir.pin'), ('distributed', 'ceph.dir.pin.distributed'), ('random', 'ceph.dir.pin.random')]:
    result[field] = fs.getxattr(base, xattr).decode('utf-8')
print(json.dumps(result))
`)

// pinOverrides is the set of directory pin overrides of one filesystem that
// are not restored yet, keyed by directory and pin field: one override per
// field, so an override never captures another's applied value as its
// previous one. The setup gate taken by every subvolume operation serializes
// its use, so it has no lock of its own.
type pinOverrides struct {
	byField map[string]*PinOverrideHandle
}

// pinOverrideKind is the cluster extension that holds the pin overrides of
// every filesystem of the cluster.
const pinOverrideKind = "cephfs/subvolume.pins"

// pinOverrideStore holds the overrides of each filesystem of one cluster,
// keyed by the filesystem's core. The setup gate of the cluster's filesystem
// registry guards it, as it guards each pinOverrides. A removed filesystem's
// entry stays in the map but is inert: no operation admits that core again,
// and a filesystem created later under the same name gets a new core and so
// a new, empty entry. The store lives as long as its cluster.
type pinOverrideStore struct {
	byCore map[*fsbase.Core]*pinOverrides
}

// pinOverridesOf returns the overrides of the filesystem of core, creating
// them on first use. The caller holds the setup gate.
func pinOverridesOf(core *fsbase.Core) *pinOverrides {
	store := servicehook.Extension(core.Cluster(), pinOverrideKind, func() any {
		return &pinOverrideStore{byCore: make(map[*fsbase.Core]*pinOverrides)}
	}).(*pinOverrideStore)
	pins := store.byCore[core]
	if pins == nil {
		pins = &pinOverrides{}
		store.byCore[core] = pins
	}
	return pins
}

// tracked returns the override of key, or nil.
func (p *pinOverrides) tracked(key string) *PinOverrideHandle { return p.byField[key] }

// track records change as the override of key.
func (p *pinOverrides) track(key string, change *PinOverrideHandle) {
	if p.byField == nil {
		p.byField = make(map[string]*PinOverrideHandle)
	}
	p.byField[key] = change
}

// forget releases a field once restored or confirmed to have an outside value.
func (p *pinOverrides) forget(key string) { delete(p.byField, key) }

// allowRemoval runs under the same setup gate as pin acquisition and Restore.
func (p *pinOverrides) allowRemoval(target *volumeRecord) error {
	for _, change := range p.byField {
		if change.target.identity == target {
			return servicehook.Invalid(fmt.Errorf("restore the %s pin override at %s before removal", change.setting.Type, change.state.path))
		}
	}
	return nil
}
