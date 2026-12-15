package subvolume

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

const (
	retainedInfo   = "fs subvolume info fixture volume --group_name group --format json"
	retainedNames  = "fs subvolume snapshot ls fixture volume --group_name group --format json"
	retainedRM     = "fs subvolume rm fixture volume --group_name group --retain-snapshots"
	retainedSource = `{"type":"subvolume","state":"snapshot-retained"}`
)

func TestRetentionLostReply(t *testing.T) {
	_, ctr, volume, snap := snapshotFixture(t)
	ctr.Output["fixture /volumes/group/volume/.snap/checkpoint"] = "55"
	ctr.Output["fixture /volumes/group/volume/.snap/caller"] = "65"
	ctr.Output[retainedNames] = `[{"name":"checkpoint"}]`
	ctr.Fail = retainedRM
	if err := volume.RemoveRetainingSnapshots(t.Context()); err == nil || volume.identity.retention == nil {
		t.Fatalf("uncertain removal lost: %v", err)
	}
	ctr.Calls = nil
	if volume.Remove(t.Context()) == nil || snap.Remove(t.Context()) == nil {
		t.Fatal("uncertain removal allowed mutation")
	}
	for _, bad := range []string{ctr.Output[retainedInfo], `{"state":"snapshot-retained"}`, `{"type":"subvolume","state":"snapshot-retained","path":"/live"}`} {
		ctr.Output[retainedInfo] = bad
		if volume.RemoveRetainingSnapshots(t.Context()) == nil {
			t.Fatal("accepted live or incomplete state", bad)
		}
	}
	ctr.Output[retainedInfo] = retainedSource
	ctr.Output[retainedNames] = "[]"
	if volume.RemoveRetainingSnapshots(t.Context()) == nil {
		t.Fatal("accepted lost snapshot")
	}
	ctr.Output[retainedNames] = `[{"name":"checkpoint"}]`
	if err := volume.RemoveRetainingSnapshots(t.Context()); err != nil {
		t.Fatal(err)
	}
	if volume.Resize(t.Context(), 1) == nil || volume.Remove(t.Context()) == nil {
		t.Fatal("retained live operation admitted")
	}
	ctr.Output[retainedInfo] = `{"type":"subvolume","state":"complete","path":"/replacement"}`
	if snap.Remove(t.Context()) == nil {
		t.Fatal("removed snapshot after recreation")
	}
	ctr.Output[retainedInfo] = retainedSource
	key := "fs subvolume snapshot info fixture volume checkpoint --group_name group --format json"
	saved := ctr.Output[key]
	ctr.Output[key] = `{"created_at":"2026-10-03 00:01:00.123456","data_pool":"additional","has_pending_clones":"yes","pending_clones":[{"name":"copy"}]}`
	if !errors.Is(snap.Remove(t.Context()), ceph.ErrInvalidRequest) {
		t.Fatal("pending clone failed to protect snapshot")
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, "rm") {
			t.Fatal("unexpected removal", call)
		}
	}
	ctr.Output[key] = saved
	ctr.Output["fixture /volumes/group/volume/.snap/checkpoint"] = "56"
	if sErr := snap.Remove(t.Context()); sErr == nil {
		t.Fatal("replacement with matching timestamp accepted")
	}
	ctr.Output["fixture /volumes/group/volume/.snap/checkpoint"] = "55"
	ctr.Output[key] = strings.Replace(saved, ".123456", ".123495", 1)
	listing := "fs subvolume ls fixture --group_name group --format json"
	ctr.Output[listing] = "null"
	if snap.Remove(t.Context()) == nil {
		t.Fatal("incomplete list proved disappearance")
	}
	ctr.Calls = nil
	ctr.Output[listing] = "[]"
	if err := snap.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, "rm") {
			t.Fatal("repeated removal", call)
		}
	}
}

func TestRetainedExternalSnapshotSurvives(t *testing.T) {
	_, ctr, v, s := snapshotFixture(t)
	ctr.Output["fixture /volumes/group/volume/.snap/checkpoint"] = "55"
	ctr.Output["fixture /volumes/group/volume/.snap/caller"] = "65"
	ctr.Output[retainedNames] = `[{"name":"checkpoint"},{"name":"caller"}]`
	ctr.Output["fs subvolume snapshot info fixture volume caller --group_name group --format json"] = `{"created_at":"time","data_pool":"additional","has_pending_clones":"no"}`
	ctr.Output["fs subvolume snapshot getpath fixture volume caller --group_name group"] = "/volumes/group/volume/.snap/caller/unique-id"
	if v.RemoveRetainingSnapshots(t.Context()) == nil {
		t.Fatal("unconfirmed retention accepted")
	}
	ctr.Output[retainedInfo] = retainedSource
	if err := v.RemoveRetainingSnapshots(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctr.Output["fs subvolume ls fixture --group_name group --format json"] = `[{"name":"volume"}]`
	ctr.Output[retainedNames] = `[{"name":"caller"}]`
	ctr.Calls = nil
	if err := s.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, "rm") && !slices.Contains(call, "checkpoint") {
			t.Fatal("mutated external snapshot or source", call)
		}
	}
	if len(v.identity.retention.snapshots) != 1 || v.identity.retention.snapshots["caller"].createdAt != "time" {
		t.Fatal("lost caller snapshot")
	}
}

func TestRawRetentionCannotBeAdopted(t *testing.T) {
	_, ctr, v, s := snapshotFixture(t)
	ctr.Output["fixture /volumes/group/volume/.snap/checkpoint"] = "55"
	ctr.Output["fixture /volumes/group/volume/.snap/caller"] = "65"
	ctr.Output[retainedInfo] = retainedSource
	if v.RemoveRetainingSnapshots(t.Context()) == nil || s.Remove(t.Context()) == nil {
		t.Fatal("raw retention adopted")
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, "rm") {
			t.Fatal("repeated removal", call)
		}
	}
}
