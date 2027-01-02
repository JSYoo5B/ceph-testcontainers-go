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
	if err := checkRankUnchanged("counter", before, d, before); err != nil {
		t.Fatalf("stable assignment refused: %v", err)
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
		if err := checkRankUnchanged("counter", before, d, &after); !errors.Is(err, ceph.ErrSampleChanged) {
			t.Fatalf("%+v: %v", after, err)
		}
	}
}

// A rank that changes hands while its counters are read names both daemons.
func TestMDSCountersNamesARankChange(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*readOnlyControl)
		want   []string
	}{
		{"successor", func(ctr *readOnlyControl) { ctr.active[0].Name, ctr.active[0].GID = "fixture-1", 4203 }, []string{"Name:fixture-1", "GID:4203"}},
		{"no-active", func(ctr *readOnlyControl) { ctr.active[0].State = "up:replay" }, []string{"no active daemon"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fs, ctr, active, _ := readOnlyFixture(t)
			active.identity.container.(*stoppedMDSDaemon).state.StartedAt = "start"
			ctr.Output["tell mds.4199 counter schema"] = `{"mds":[{"labels":{},"counters":{"n":{"type":2}}}]}`
			ctr.Output["tell mds.4199 counter dump"] = `{"mds":[{"labels":{},"counters":{"n":1}}]}`
			fs.base().Cluster().Container = &cephFSDependencyControl{Container: ctr, afterRead: func(args []string) {
				if strings.Contains(strings.Join(args, " "), "tell mds.4199 counter dump") {
					test.change(ctr)
				}
			}}
			_, err := fs.MDSCounters(t.Context(), 0, "mds")
			if !errors.Is(err, ceph.ErrSampleChanged) || errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("rank change: %v", err)
			}
			for _, want := range append([]string{"MDS rank 0 changed during counter read from", "Name:fixture-0", "GID:4199"}, test.want...) {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%v lacks %q", err, want)
				}
			}
		})
	}
}

func TestMDSCountersRefusesANegativeRankBeforeAnyCommand(t *testing.T) {
	fs, ctr, _, _ := readOnlyFixture(t)
	if _, err := fs.MDSCounters(t.Context(), -1, "mds"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "negative MDS rank -1") || len(ctr.Calls) != 0 {
		t.Fatalf("negative rank: %v, commands %q", err, ctr.Calls)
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
