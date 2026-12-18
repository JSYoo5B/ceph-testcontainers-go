package cephfs

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestCounterRankIdentity(t *testing.T) {
	d := MDSDaemonStatus{Name: "a", Rank: 0, GID: 4, State: "up:active", Owned: true}
	before := &FilesystemStatus{FilesystemID: 1, FilesystemName: "fs", Active: []MDSDaemonStatus{d}}
	if !sameCounterRank(before, d, before) {
		t.Fatal("stable assignment refused")
	}
	for _, change := range []func(*FilesystemStatus){
		func(s *FilesystemStatus) { s.FilesystemID++ },
		func(s *FilesystemStatus) { s.FilesystemName = "other" },
		func(s *FilesystemStatus) { s.Active[0].GID++ },
		func(s *FilesystemStatus) { s.Active[0].Rank++ },
		func(s *FilesystemStatus) { s.Active[0].Owned = false },
		func(s *FilesystemStatus) { s.Active[0].State = "up:replay" },
	} {
		after := *before
		after.Active = []MDSDaemonStatus{d}
		change(&after)
		if sameCounterRank(before, d, &after) {
			t.Fatal(after)
		}
	}
}

// MDSCounters selects the daemon by its creation identity and refuses an
// edited descriptor before any counter command, as the other owned-MDS
// operations do. Swapped IDs keep rank 0 reported as owned, so only the
// identity check stops the read of the standby's container.
func TestMDSCountersRefusesAnEditedDescriptor(t *testing.T) {
	counterCalls := func(ctr *readOnlyControl) bool {
		return slices.ContainsFunc(ctr.Calls, func(call []string) bool { return strings.Contains(strings.Join(call, " "), " counter ") })
	}
	fixture := func() (*Filesystem, *readOnlyControl, *MDS, *MDS) {
		fs, ctr, active, standby := readOnlyFixture(t)
		active.identity.container.(*stoppedMDSDaemon).state.StartedAt = "start"
		standby.identity.container.(*stoppedMDSDaemon).state.StartedAt = "start"
		ctr.Output["tell mds.4199 counter schema"] = `{"mds":[{"labels":{},"counters":{"n":{"type":2}}}]}`
		ctr.Output["tell mds.4199 counter dump"] = `{"mds":[{"labels":{},"counters":{"n":1}}]}`
		return fs, ctr, active, standby
	}
	fs, _, active, _ := fixture()
	sample, err := fs.MDSCounters(t.Context(), 0, "mds")
	if err != nil || sample.ContainerID != active.identity.cid || sample.StartedAt != "start" || sample.Active.GID != 4199 {
		t.Fatalf("unedited descriptor: %+v, %v", sample, err)
	}
	fs, ctr, active, standby := fixture()
	active.ID, standby.ID = standby.ID, active.ID
	if sample, err := fs.MDSCounters(t.Context(), 0, "mds"); !errors.Is(err, ceph.ErrInvalidRequest) || counterCalls(ctr) {
		t.Fatalf("edited descriptor: counter commands sent %t, %+v, %v", counterCalls(ctr), sample, err)
	}
}
