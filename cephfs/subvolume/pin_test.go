package subvolume

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fstest"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestCephFSPinValidationAndOwnershipBeforeCommands(t *testing.T) {
	for _, setting := range []PinSetting{{}, {Type: "other"}, {Type: PinExport, Value: -2}, {Type: PinExport, Value: 0.5}, {Type: PinExport, Value: math.Inf(1)}, {Type: PinDistributed, Value: 2}, {Type: PinRandom, Value: -0.01}, {Type: PinRandom, Value: 1.01}, {Type: PinRandom, Value: math.NaN()}} {
		_, control, volume, _ := cephFSPinFixture()
		if change, err := volume.OverridePin(t.Context(), setting); change != nil || err == nil || len(control.calls) != 0 {
			t.Fatalf("invalid pin setting executed commands: %+v handle=%v error=%v", setting, change, err)
		}
	}
	fs, control, volume, _ := cephFSPinFixture()
	foreign := *volume
	foreign.identity = &volumeRecord{Volume: volbase.Volume{Core: fsbase.NewCore(fsbase.Params{}), Ready: true}}
	if change, err := (&foreign).OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1}); change != nil || err == nil || len(control.calls) != 0 {
		t.Fatal("foreign resource was adopted")
	}
	if _, err := (&foreign).PinPolicy(t.Context()); err == nil || len(control.calls) != 0 {
		t.Fatal("foreign resource policy was queried")
	}
	testhelper.TestSetClosed(fs.Core.Cluster(), true)
	if change, err := volume.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1}); change != nil || err == nil || len(control.calls) != 0 {
		t.Fatal("closed cluster queried or changed directory pins")
	}
}

func TestCephFSPinNativeBasePrivateNamesAndSharedRestore(t *testing.T) {
	fs, control, volume, group := cephFSPinFixture()
	volume.Name, volume.GroupName, volume.Path, volume.FilesystemName = "foreign", "other", "/foreign", "other-fs"
	policy, err := volume.PinPolicy(t.Context())
	if err != nil || policy.Path != "/volumes/group/volume" || policy.Inode != 103 || policy.ExportRank != 0 {
		t.Fatalf("subvolume read used data/public path instead of captured native base: %+v error=%v", policy, err)
	}
	change, err := volume.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(control.mutations[0], []string{"fs", "subvolume", "pin", "fixture", "volume", "export", "1", "--group_name", "group"}) {
		t.Fatalf("public handle edits redirected mutation: %v", control.mutations)
	}
	if _, err := volume.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: -1}); err == nil || len(control.mutations) != 1 {
		t.Fatal("overlapping same-field override accepted")
	}
	copy := *change
	if err := copy.Restore(t.Context()); err != nil || len(pinOverridesOf(fs.Core).byField) != 0 || control.policies[change.state.path].ExportRank != 0 {
		t.Fatalf("copy did not restore shared override: %v", err)
	}
	testhelper.TestSetClosed(fs.Core.Cluster(), true)
	if err := change.Restore(t.Context()); err != nil || len(control.mutations) != 2 {
		t.Fatal("verified restore was not idempotent after cluster termination")
	}
	testhelper.TestSetClosed(fs.Core.Cluster(), false)
	group.Name, group.Path = "foreign", "/foreign"
	groupChange, err := group.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1})
	if err != nil || !slices.Equal(control.mutations[2], []string{"fs", "subvolumegroup", "pin", "fixture", "group", "export", "1"}) {
		t.Fatalf("group mutation changed target or used a subvolume command: %v error=%v", control.mutations, err)
	}
	if err := groupChange.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCephFSPinIndependentFieldsPreserveOutsidePolicies(t *testing.T) {
	_, control, _, group := cephFSPinFixture()
	groupPath := group.identity.Path
	control.policies[groupPath].Distributed = true
	control.policies[groupPath].RandomProbability = 0.01
	export, err := group.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	distributed, err := group.OverridePin(t.Context(), PinSetting{Type: PinDistributed, Value: 0})
	if err != nil {
		t.Fatal(err)
	}
	// Another field changes outside this lease; restoring export preserves it.
	control.policies[groupPath].RandomProbability = 0.005
	if err := export.Restore(t.Context()); err != nil || control.policies[groupPath].ExportRank != 0 || control.policies[groupPath].Distributed || control.policies[groupPath].RandomProbability != 0.005 {
		t.Fatalf("restoring one policy overwrote another: %+v error=%v", control.policies[groupPath], err)
	}
	if err := distributed.Restore(t.Context()); err != nil || !control.policies[groupPath].Distributed || control.policies[groupPath].RandomProbability != 0.005 {
		t.Fatal("restoration did not preserve independent policy edits")
	}
}

func TestCephFSPinRestoreRejectsOutsideFieldOrResourceChanges(t *testing.T) {
	for _, scenario := range []string{"inode", "subvolume path", "birth time", "filesystem", "pool", "removed"} {
		t.Run(scenario, func(t *testing.T) {
			fs, control, volume, _ := cephFSPinFixture()
			change, err := volume.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1})
			if err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "inode":
				control.policies[change.state.path].Inode++
			case "subvolume path":
				control.native.Output["fs subvolume info fixture volume --group_name group --format json"] = strings.ReplaceAll(control.native.Output["fs subvolume info fixture volume --group_name group --format json"], "unique-id", "replacement")
			case "birth time":
				control.native.Output["fs subvolume info fixture volume --group_name group --format json"] = strings.ReplaceAll(control.native.Output["fs subvolume info fixture volume --group_name group --format json"], ".123456", ".987654")
			case "filesystem":
				control.native.Output["fs dump --format json"] = strings.ReplaceAll(control.native.Output["fs dump --format json"], `"id":41`, `"id":42`)
			case "pool":
				control.native.Output["osd pool ls detail --format json"] = strings.ReplaceAll(control.native.Output["osd pool ls detail --format json"], `"pool_id":1`, `"pool_id":99`)
			case "removed":
				volume.identity.Removed = true
			}
			if err := change.Restore(t.Context()); err == nil || len(control.mutations) != 1 || len(pinOverridesOf(fs.Core).byField) != 1 {
				t.Fatalf("outside %s change was overwritten: error=%v mutations=%v", scenario, err, control.mutations)
			}
		})
	}
}

func TestCephFSPinRankFeasibilityRequiresOwnedActiveNativeRank(t *testing.T) {
	for _, scenario := range []string{"outside topology", "foreign daemon", "recovering daemon", "replaced filesystem"} {
		_, control, volume, _ := cephFSPinFixture()
		rank := float64(1)
		switch scenario {
		case "outside topology":
			rank = 2
		case "foreign daemon":
			control.ranks.Active[1].Owned = false
		case "recovering daemon":
			control.ranks.Active[1].State = "up:replay"
		case "replaced filesystem":
			control.ranks.FilesystemID = 42
		}
		if change, err := volume.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: rank}); change != nil || err == nil || len(control.mutations) != 0 {
			t.Fatalf("infeasible %s rank accepted: handle=%v error=%v", scenario, change, err)
		}
	}
}

func TestCephFSPinUncertainApplyAndRestoreRemainReconciliable(t *testing.T) {
	for _, scenario := range []string{"apply lost reply", "apply false success", "apply readback failure", "restore lost reply", "restore false success"} {
		t.Run(scenario, func(t *testing.T) {
			fs, control, volume, _ := cephFSPinFixture()
			control.lostReply = scenario == "apply lost reply"
			control.falseSuccess = scenario == "apply false success"
			control.failReadAfterMutation = scenario == "apply readback failure"
			change, err := volume.OverridePin(t.Context(), PinSetting{Type: PinExport, Value: 1})
			if change == nil || (strings.HasPrefix(scenario, "apply") && err == nil) || (!strings.HasPrefix(scenario, "apply") && err != nil) {
				t.Fatalf("uncertain apply lost its handle/error: handle=%v error=%v", change, err)
			}
			control.lostReply, control.falseSuccess, control.failReadAfterMutation = false, false, false
			if scenario == "restore lost reply" || scenario == "restore false success" {
				control.lostReply = scenario == "restore lost reply"
				control.falseSuccess = scenario == "restore false success"
				if err := change.Restore(t.Context()); err == nil || change.state.restored || len(pinOverridesOf(fs.Core).byField) == 0 {
					t.Fatal("uncertain restore was marked complete before verified readback")
				}
				control.lostReply, control.falseSuccess = false, false
			}
			if err := change.Restore(t.Context()); err != nil || !change.state.restored || len(pinOverridesOf(fs.Core).byField) != 0 || control.policies[change.state.path].ExportRank != 0 {
				t.Fatalf("fresh-context restoration did not reconcile original policy: %v", err)
			}
			if scenario == "restore lost reply" && len(control.mutations) != 2 {
				t.Fatal("retry repeated a native restore that already persisted")
			}
		})
	}
}

func TestCephFSPinVirtualDefaultsAndNativeProbabilityPrecision(t *testing.T) {
	_, control, volume, _ := cephFSPinFixture()
	base := "/volumes/group/volume"
	control.policies[base].ExportRank = -1
	policy, err := volume.PinPolicy(t.Context())
	if err != nil || policy.ExportRank != -1 || policy.Distributed || policy.RandomProbability != 0 {
		t.Fatalf("virtual defaults treated as missing xattrs: %+v %v", policy, err)
	}
	change, err := volume.OverridePin(t.Context(), PinSetting{Type: PinRandom, Value: 0.123456789})
	if err != nil || change.state.applied != 0.123457 {
		t.Fatalf("native probability canonicalization rejected successful value: %+v %v", change, err)
	}
	if err := change.Restore(t.Context()); err != nil || control.policies[base].RandomProbability != 0 {
		t.Fatal("random policy was not restored to its virtual default")
	}
	for _, malformed := range []string{`{`, `{}`, `{"path":"/volumes/group/volume","inode":1,"export":"-1","distributed":"2","random":"0"}`, `{"path":"/volumes/group/volume","inode":1,"export":"-1","distributed":"0","random":"NaN"}`} {
		control.override = malformed
		if _, err := volume.PinPolicy(t.Context()); err == nil {
			t.Errorf("malformed virtual policy accepted: %s", malformed)
		}
	}
}

type cephFSPinTestControl struct {
	testcontainers.Container
	native                  *poolFixtureContainer
	policies                map[string]*PinPolicy
	calls, mutations        [][]string
	lostReply, falseSuccess bool
	failReadAfterMutation   bool
	override                string
	ranks                   fsbase.ActiveRanks
}

func cephFSPinFixture() (*fstest.Filesystem, *cephFSPinTestControl, *Subvolume, *Group) {
	fs, native := subvolumeFixture()
	native.Output["fs dump --format json"] = `{"filesystems":[{"id":41,"mdsmap":{"fs_name":"fixture","max_mds":2,"metadata_pool":1,"data_pools":[2,3],"info":{"a":{"name":"a","rank":0,"gid":101,"state":"up:active"},"b":{"name":"b","rank":1,"gid":102,"state":"up:active"}}}}],"standbys":[]}`
	// The owned-rank view cephfs derives from the FSMap and its MDS roster:
	// two owned active ranks.
	control := &cephFSPinTestControl{native: native, policies: map[string]*PinPolicy{
		"/volumes/group":        {Path: "/volumes/group", Inode: 102, ExportRank: 0},
		"/volumes/group/volume": {Path: "/volumes/group/volume", Inode: 103, ExportRank: 0},
	}, ranks: fsbase.ActiveRanks{FilesystemID: 41, MaxMDS: 2, Active: []fsbase.ActiveRank{
		{Rank: 0, State: "up:active", Owned: true}, {Rank: 1, State: "up:active", Owned: true},
	}}}
	fs.ActiveRanks = func(context.Context) (*fsbase.ActiveRanks, error) {
		ranks := control.ranks
		ranks.Active = slices.Clone(ranks.Active)
		return &ranks, nil
	}
	fs.Core.Cluster().Container = control
	volume := newSubvolume(&volumeRecord{Volume: volbase.Volume{
		Core: fs.Core, FilesystemID: 41, Name: "volume", Group: "group", Path: "/volumes/group/volume/unique-id", CreatedAt: "2026-10-03 00:00:01.123456", Ready: true,
	}})
	group := &Group{Name: "group", FilesystemName: "fixture", Path: "/volumes/group", identity: &volumeRecord{Volume: volbase.Volume{
		Core: fs.Core, FilesystemID: 41, Name: "group", Path: "/volumes/group", CreatedAt: "2026-10-03 00:00:00.123456", Ready: true,
	}}}
	return fs, control, volume, group
}

func (c *cephFSPinTestControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	c.calls = append(c.calls, slices.Clone(args))
	if args[len(args)-1] == mgrcommand.DescriptionsCommand {
		return 0, cephFSPinTestStream([]byte(fstest.ManagerCommands)), nil
	}
	if args[0] == "python3" {
		if c.failReadAfterMutation && len(c.mutations) > 0 {
			return 0, nil, errors.New("native readback unavailable")
		}
		policy := c.policies[args[len(args)-1]]
		data, _ := json.Marshal(map[string]any{"path": policy.Path, "inode": policy.Inode, "export": strconv.Itoa(policy.ExportRank), "distributed": strconv.Itoa(int(pinValue(policy, PinDistributed))), "random": strconv.FormatFloat(policy.RandomProbability, 'g', 6, 64)})
		if c.override != "" {
			data = []byte(c.override)
		}
		return 0, cephFSPinTestStream(data), nil
	}
	module := args[3:]
	if slices.Equal(module, []string{"mgr", "dump", "--format", "json"}) {
		return 0, cephFSPinTestStream([]byte(fstest.ManagerMap)), nil
	}
	if len(module) >= 7 && module[0] == "fs" && module[2] == "pin" {
		c.mutations = append(c.mutations, slices.Clone(module))
		base := "/volumes/group"
		if module[1] == "subvolume" {
			base += "/volume"
		}
		value, _ := strconv.ParseFloat(module[6], 64)
		if !c.falseSuccess {
			switch PinType(module[5]) {
			case PinExport:
				c.policies[base].ExportRank = int(value)
			case PinDistributed:
				c.policies[base].Distributed = value == 1
			case PinRandom:
				c.policies[base].RandomProbability = value
			}
		}
		if c.lostReply {
			return 0, nil, context.Canceled
		}
		return 0, cephFSPinTestStream(nil), nil
	}
	return c.native.Exec(ctx, args, opts...)
}

func cephFSPinTestStream(data []byte) io.Reader {
	var stream bytes.Buffer
	header := [8]byte{byte(stdcopy.Stdout)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	stream.Write(header[:])
	stream.Write(data)
	return &stream
}

func TestRemovalRequiresOnlyTheTargetPinOverridesRestored(t *testing.T) {
	_, control, volume, group := cephFSPinFixture()
	setting := PinSetting{Type: PinExport, Value: 1}
	volumePin, err := volume.OverridePin(t.Context(), setting)
	if err != nil {
		t.Fatal(err)
	}
	groupPin, err := group.OverridePin(t.Context(), setting)
	if err != nil {
		t.Fatal(err)
	}
	for _, remove := range []func(context.Context) error{volume.Remove, group.Remove} {
		if err := remove(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "export pin override") {
			t.Fatalf("remove with a live pin: %v", err)
		}
	}
	if volume.identity.removalAttempted || group.identity.removalAttempted {
		t.Fatal("removal started while a pin was held")
	}
	if err := volumePin.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := volume.Remove(t.Context()); err != nil {
		t.Fatalf("unrelated group pin blocked subvolume removal: %v", err)
	}
	if control.policies[group.Path].ExportRank != 1 {
		t.Fatal("subvolume removal changed the group pin")
	}
	if err := groupPin.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := group.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestOutsidePinValueReleasesOnlyItsOwnRemovalGuard(t *testing.T) {
	fs, control, volume, group := cephFSPinFixture()
	for _, target := range []struct {
		override func(context.Context, PinSetting) (*PinOverrideHandle, error)
		remove   func(context.Context) error
	}{{volume.OverridePin, volume.Remove}, {group.OverridePin, group.Remove}} {
		change, err := target.override(t.Context(), PinSetting{Type: PinExport, Value: 1})
		if err != nil {
			t.Fatal(err)
		}
		other, err := target.override(t.Context(), PinSetting{Type: PinDistributed, Value: 1})
		if err != nil {
			t.Fatal(err)
		}
		copyHandle := *change
		policy := control.policies[change.state.path]
		policy.ExportRank = -1
		before := len(control.mutations)
		if err := change.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || policy.ExportRank != -1 || len(control.mutations) != before {
			t.Fatalf("outside value: %+v, err=%v", policy, err)
		}
		if err := target.remove(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "distributed") {
			t.Fatalf("remaining field did not guard removal: %v", err)
		}
		newPin, err := target.override(t.Context(), PinSetting{Type: PinExport, Value: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := copyHandle.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || policy.ExportRank != 1 {
			t.Fatalf("stale copy affected replacement override: %+v, err=%v", policy, err)
		}
		if err := newPin.Restore(t.Context()); err != nil || policy.ExportRank != -1 {
			t.Fatalf("restore new override: %+v, %v", policy, err)
		}
		if err := other.Restore(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := target.remove(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(pinOverridesOf(fs.Core).byField) != 0 {
		t.Fatal("pin entries remain after removal")
	}
}

func TestCephFSPinRestoreUnavailableHandleIsInvalidRequest(t *testing.T) {
	fs, _, _, _ := cephFSPinFixture()
	for name, change := range map[string]*PinOverrideHandle{
		"nil":          nil,
		"zero":         {},
		"missingState": {filesystem: fs.Core},
	} {
		if err := change.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || err.Error() != "CephFS pin override is unavailable" {
			t.Fatalf("%s handle Restore = %v, want ErrInvalidRequest", name, err)
		}
	}
}
