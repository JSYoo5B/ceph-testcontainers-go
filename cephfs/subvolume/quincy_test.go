package subvolume

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

// The volumes module before Quincy 17.2.4 lists no fs subvolumegroup info.
// Every call that needs it refuses before a change.
func TestCephFSGroupCallsWithoutGroupInfoRefuseBeforeAChange(t *testing.T) {
	for name, call := range map[string]func(context.Context, *Group) error{
		"create group": func(ctx context.Context, g *Group) error {
			handle, err := createGroup(ctx, g.identity.Core, GroupConfig{Name: "fresh"})
			if handle != nil {
				t.Error("refused creation returned a handle")
			}
			return err
		},
		"group info": func(ctx context.Context, g *Group) error {
			_, err := groupInfo(ctx, g.identity.Core, "group")
			return err
		},
		"inherited group layout": func(ctx context.Context, g *Group) error {
			_, err := create(ctx, g.identity.Core, Config{Name: "fresh", GroupName: "group"})
			return err
		},
		"resize": func(ctx context.Context, g *Group) error { return g.Resize(ctx, 1<<20) },
		"remove": func(ctx context.Context, g *Group) error { return g.Remove(ctx) },
	} {
		t.Run(name, func(t *testing.T) {
			fs, ctr := subvolumeFixture()
			testhelper.TestSetCephVersion(fs.Core.Cluster(), "17.2.9")
			ctr.Output["tell mgr version"] = `{"version":"17.2.3","release":"quincy","release_type":"stable"}`
			t.Cleanup(mgrcommand.Hide(fs.Core.Cluster(), "fs", "subvolumegroup", "info"))
			ctr.Output["fs subvolumegroup ls fixture --format json"] = `[{"name":"group"}]`
			group := &Group{Name: "group", FilesystemName: "fixture", Path: "/volumes/group", identity: &volumeRecord{Volume: volbase.Volume{
				Core: fs.Core, FilesystemID: 41, Name: "group", Path: "/volumes/group", CreatedAt: "2026-10-03 00:00:00.123456", Ready: true}}}
			err := call(t.Context(), group)
			var refusal *ceph.OperationError
			if !errors.Is(err, ceph.ErrUnsupported) || !errors.As(err, &refusal) || refusal.Version != "17.2.3" || refusal.Target != "active MGR" || refusal.Capability != "fs subvolumegroup info" {
				t.Fatalf("error = %v, want ceph.ErrUnsupported for fs subvolumegroup info on 17.2.3", err)
			}
			for _, call := range ctr.Calls {
				if slices.Contains(call, "create") || slices.Contains(call, "resize") || slices.Contains(call, "rm") {
					t.Fatalf("refused call reached a native change: %v", call)
				}
			}
			assertAdmissionReleased(t, fs)
		})
	}
}

// The volumes module before Quincy 17.2.4 lists the default group's directory.
// It accepts every other listed name for a group, so those stay.
func TestCephFSGroupNamesOmitOnlyTheDefaultGroup(t *testing.T) {
	fs, ctr := subvolumeFixture()
	ctr.Output["fs subvolumegroup ls fixture --format json"] = `[{"name":"_nogroup"},{"name":"tenant"},{"name":"_index"},{"name":"_legacy"}]`
	if names, err := groupNames(t.Context(), fs.Core); err != nil || !slices.Equal(names, []string{"_index", "_legacy", "tenant"}) {
		t.Fatalf("group names = %v, %v", names, err)
	}
}

// unlistedPendingClones is the snapshot info of Quincy 17.2.0 to 17.2.3 while
// a clone is pending: the flag without a list.
const unlistedPendingClones = `{"created_at":"2026-10-03 00:01:00.123456","data_pool":"additional","has_pending_clones":"yes"}`

func TestCephFSSnapshotWithUnlistedPendingClones(t *testing.T) {
	fs, ctr, _, snapshot := snapshotFixture(t)
	ctr.Output["fs subvolume snapshot info fixture volume checkpoint --group_name group --format json"] = unlistedPendingClones
	info, err := lookupSnapshot(t.Context(), fs.Core, "volume", "group", "checkpoint")
	if err != nil || !info.HasPendingClones || len(info.PendingClones) != 0 {
		t.Fatalf("unlisted pending clones: %+v %v", info, err)
	}
	if err := snapshot.Remove(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("removal of a snapshot with unlisted pending clones: %v", err)
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, "rm") {
			t.Fatal("protected snapshot reached native removal", call)
		}
	}
	if clone, err := snapshot.Clone(t.Context(), CloneConfig{Name: "copy", GroupName: "restores"}); err != nil || clone == nil {
		t.Fatalf("second clone of a snapshot with unlisted pending clones: %v", err)
	}
}

// Without names the pending clone can be the canceled one, so Cancel waits for
// the snapshot to have none and RemovePartial refuses until then.
func TestCephFSCloneCancelWaitsForUnlistedPendingClones(t *testing.T) {
	const key = "fs subvolume snapshot info fixture volume checkpoint --group_name group --format json"
	_, ctr, clone := cloneLifecycleFixture(t)
	ctr.cancelApplies = false
	ctr.Output["fs clone status fixture copy --group_name restores --format json"] = cloneLifecycleStatus("canceled")
	ctr.Output["fixture /volumes/restores/copy"] = strings.ReplaceAll(ctr.Output["fixture /volumes/restores/copy"], `"state":"pending"`, `"state":"canceled"`)
	released := ctr.Output[key]
	ctr.Output[key] = unlistedPendingClones
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := clone.Cancel(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancel with an unlisted pending clone: %v, want to wait until the deadline", err)
	}
	if err := clone.RemovePartial(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("partial removal with an unlisted pending clone: %v", err)
	}
	ctr.Output[key] = strings.NewReplacer(`"yes"`, `"no"`, `,"pending_clones":[{"name":"copy","target_group":"restores"}]`, ``).Replace(released)
	if err := clone.Cancel(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := clone.RemovePartial(t.Context()); err != nil {
		t.Fatal(err)
	}
}
