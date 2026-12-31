package expect

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
)

func minute(n int) time.Time { return time.Date(2026, 1, 8, 14, n, 0, 0, time.UTC) }

// taken is the schedule's state after n snapshots, one per minute, of which
// all but the newest two are pruned.
func taken(n int) snapschedule.Status {
	s := snapschedule.Status{Path: "/backup", Schedule: "1m", Active: true, Start: minute(0), Added: minute(0), Retention: map[string]int{"n": 2}, Created: n, Pruned: max(0, n-2)}
	if n > 0 {
		s.First, s.Last = minute(1), minute(n)
	}
	return s
}

func snapshotName(n int) string {
	return "scheduled-" + minute(n).Format("2006-01-02-15_04_05") + "_UTC"
}

func listed(status snapschedule.Status, names ...string) snapschedule.SnapshotListing {
	return snapschedule.SnapshotListing{FilesystemID: 3, Inode: 10, Status: status, Names: names}
}

func TestSnapshotRetentionMatchesTheNewestSnapshots(t *testing.T) {
	pruning := taken(6)
	pruning.Pruned--
	for name, test := range map[string]struct {
		count    int
		history  []snapschedule.Status
		observed snapschedule.SnapshotListing
	}{
		"consecutive": {2, []snapschedule.Status{taken(0), taken(1), taken(2)}, listed(taken(3), snapshotName(2), snapshotName(3))},
		// The times of 3 and 4 were never observed, but 5 and 6 were.
		"after a jump":               {2, []snapschedule.Status{taken(2), taken(5)}, listed(taken(6), snapshotName(5), snapshotName(6))},
		"after a pruning-only state": {2, []snapschedule.Status{taken(5), pruning}, listed(taken(6), snapshotName(5), snapshotName(6))},
		"names without UTC":          {2, []snapschedule.Status{taken(2)}, listed(taken(3), "scheduled-2026-01-08-14_02_00", snapshotName(3))},
		"other names": {2, []snapschedule.Status{taken(2)}, listed(taken(3), "manual", "scheduled-backup", "_scheduled-2026-01-08-14_01_00_UTC_1099511627776",
			"scheduled-2026-01-08-14_01_00_KST", snapshotName(2), snapshotName(3))},
		"count one needs no history": {1, nil, func() snapschedule.SnapshotListing {
			s := taken(3)
			s.Retention = map[string]int{"n": 1}
			return listed(s, snapshotName(3))
		}()},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := SnapshotRetention{Count: test.count, History: test.history}.Evaluate(test.observed)
			if err != nil || !got.Matched || len(got.Mismatches) != 0 {
				t.Fatalf("%v %v", got, err)
			}
			got.Observed.Names[0], got.Observed.Status.Retention["n"] = "changed", 9
			if test.observed.Names[0] == "changed" || test.observed.Status.Retention["n"] == 9 {
				t.Fatal("the result shares state with the listing")
			}
		})
	}
}

func TestSnapshotRetentionReportsEachDifference(t *testing.T) {
	type mismatch = SnapshotRetentionMismatch
	named := func(reason SnapshotRetentionMismatchReason, n int) mismatch {
		return mismatch{Reason: reason, Name: snapshotName(n)}
	}
	inactive := taken(3)
	inactive.Active = false
	mixed := taken(3)
	mixed.Retention = map[string]int{"n": 2, "h": 1}
	three := taken(3)
	three.Retention = map[string]int{"n": 3}
	for name, test := range map[string]struct {
		history  []snapschedule.Status
		observed snapschedule.SnapshotListing
		want     []mismatch
	}{
		// Two names are left, as many as wanted.
		"wrong name at the right count": {[]snapschedule.Status{taken(4), taken(5)}, listed(taken(6), snapshotName(4), snapshotName(6)), []mismatch{
			named(SnapshotRetentionMismatchMissing, 5), named(SnapshotRetentionMismatchStale, 4),
		}},
		// Nothing observed says what the fourth name is.
		"unobserved name": {[]snapschedule.Status{taken(2), taken(5)}, listed(taken(6), snapshotName(4), snapshotName(6)), []mismatch{
			named(SnapshotRetentionMismatchMissing, 5), named(SnapshotRetentionMismatchExtra, 4),
		}},
		"not pruned": {[]snapschedule.Status{taken(1), taken(2)}, listed(taken(3), snapshotName(1), snapshotName(2), snapshotName(3)), []mismatch{
			named(SnapshotRetentionMismatchStale, 1),
		}},
		"both spellings": {[]snapschedule.Status{taken(2)}, listed(taken(3), "scheduled-2026-01-08-14_02_00", snapshotName(2), snapshotName(3)), []mismatch{
			named(SnapshotRetentionMismatchExtra, 2),
		}},
		"nothing left": {[]snapschedule.Status{taken(2)}, listed(taken(3)), []mismatch{
			named(SnapshotRetentionMismatchMissing, 2), named(SnapshotRetentionMismatchMissing, 3),
		}},
		"inactive": {[]snapschedule.Status{taken(2)}, listed(inactive, snapshotName(2), snapshotName(3)), []mismatch{{Reason: SnapshotRetentionMismatchInactive}}},
		"other rules": {[]snapschedule.Status{taken(2)}, listed(mixed, snapshotName(2), snapshotName(3)), []mismatch{
			{SnapshotRetentionMismatchRule, "", "map[n:2]", "map[h:1 n:2]"},
		}},
		"other count": {[]snapschedule.Status{taken(2)}, listed(three, snapshotName(2), snapshotName(3)), []mismatch{
			{SnapshotRetentionMismatchRule, "", "map[n:2]", "map[n:3]"},
		}},
		"only the last time is known": {[]snapschedule.Status{taken(2)}, listed(taken(5), snapshotName(4), snapshotName(5)), []mismatch{
			{SnapshotRetentionMismatchHistory, "", "the times of the newest 2 snapshots", "created 5 with known times of [2 5]"},
		}},
		"one taken": {nil, listed(taken(1), snapshotName(1)), []mismatch{
			{SnapshotRetentionMismatchHistory, "", "the times of the newest 2 snapshots", "created 1 with known times of [1]"},
		}},
		"none taken": {nil, listed(taken(0)), []mismatch{
			{SnapshotRetentionMismatchHistory, "", "the times of the newest 2 snapshots", "created 0 with known times of []"},
		}},
		// The module created the entry but has not counted it yet.
		"snapshot being taken": {[]snapschedule.Status{taken(2)}, listed(taken(3), snapshotName(2), snapshotName(3), snapshotName(4)), []mismatch{
			{SnapshotRetentionMismatchMoving, snapshotName(4), "none after 2026-01-08T14:03:00Z", "2026-01-08T14:04:00Z"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := SnapshotRetention{Count: 2, History: test.history}.Evaluate(test.observed)
			if err != nil || got.Matched || !reflect.DeepEqual(got.Mismatches, test.want) {
				t.Fatalf("error %v\n got %+v\nwant %+v", err, got.Mismatches, test.want)
			}
		})
	}
}

func TestSnapshotRetentionRefusesAnInvalidExpectation(t *testing.T) {
	observed := listed(taken(3), snapshotName(2), snapshotName(3))
	changed := func(change func(*snapschedule.Status)) []snapschedule.Status {
		s := taken(2)
		change(&s)
		return []snapschedule.Status{s}
	}
	for name, want := range map[string]SnapshotRetention{
		"zero":           {},
		"negative count": {Count: -1},
		"zero state":     {Count: 2, History: []snapschedule.Status{{}}},
		"other path":     {Count: 2, History: changed(func(s *snapschedule.Status) { s.Path = "/other" })},
		"other repeat":   {Count: 2, History: changed(func(s *snapschedule.Status) { s.Schedule = "2m" })},
		"other start":    {Count: 2, History: changed(func(s *snapschedule.Status) { s.Start = minute(1) })},
		"added again":    {Count: 2, History: changed(func(s *snapschedule.Status) { s.Added = minute(1) })},
	} {
		if _, err := want.Evaluate(observed); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSnapshotRetentionRefusesMalformedInput(t *testing.T) {
	for name, change := range map[string]func(*SnapshotRetention, *snapschedule.SnapshotListing){
		"zero listing":          func(_ *SnapshotRetention, o *snapschedule.SnapshotListing) { *o = snapschedule.SnapshotListing{} },
		"no filesystem":         func(_ *SnapshotRetention, o *snapschedule.SnapshotListing) { o.FilesystemID = 0 },
		"no inode":              func(_ *SnapshotRetention, o *snapschedule.SnapshotListing) { o.Inode = 0 },
		"repeated name":         func(_ *SnapshotRetention, o *snapschedule.SnapshotListing) { o.Names[0] = o.Names[1] },
		"empty name":            func(_ *SnapshotRetention, o *snapschedule.SnapshotListing) { o.Names[0] = "" },
		"no last time":          func(_ *SnapshotRetention, o *snapschedule.SnapshotListing) { o.Status.Last = time.Time{} },
		"history after listing": func(e *SnapshotRetention, _ *snapschedule.SnapshotListing) { e.History = append(e.History, taken(4)) },
		"history out of order":  func(e *SnapshotRetention, _ *snapschedule.SnapshotListing) { slices.Reverse(e.History) },
		"negative counter":      func(e *SnapshotRetention, _ *snapschedule.SnapshotListing) { e.History[0].Pruned = -1 },
		"pruned counter back":   func(e *SnapshotRetention, _ *snapschedule.SnapshotListing) { e.History[1].Pruned = 2 },
		"two times of a snapshot": func(e *SnapshotRetention, _ *snapschedule.SnapshotListing) {
			e.History[1] = taken(3)
			e.History[1].Last = minute(9)
		},
		"time not increasing": func(e *SnapshotRetention, _ *snapschedule.SnapshotListing) { e.History[1].Last = minute(1) },
	} {
		want := SnapshotRetention{Count: 2, History: []snapschedule.Status{taken(1), taken(2)}}
		observed := listed(taken(3), snapshotName(2), snapshotName(3))
		change(&want, &observed)
		if got, err := want.Evaluate(observed); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestSnapshotRetentionKeepsTheObservedTimes(t *testing.T) {
	got, err := SnapshotRetention{Count: 2, History: []snapschedule.Status{taken(2), taken(5)}}.Evaluate(listed(taken(6), snapshotName(4), snapshotName(6)))
	if err != nil || !maps.Equal(got.Creations, map[int]time.Time{2: minute(2), 5: minute(5), 6: minute(6)}) {
		t.Fatalf("%v %v", got.Creations, err)
	}
	want := "snapshot retention of /backup every 1m want newest 2 with created=6 pruned=4 in 2 names: scheduled-2026-01-08-14_05_00_UTC missing; scheduled-2026-01-08-14_04_00_UTC extra"
	if got.String() != want {
		t.Fatalf(" got %q\nwant %q", got, want)
	}
}
