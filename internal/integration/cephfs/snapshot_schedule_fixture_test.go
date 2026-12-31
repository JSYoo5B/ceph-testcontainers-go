package cephfs_test

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
)

func TestScheduledNameTakesEitherSpellingOnce(t *testing.T) {
	five, six := time.Date(2026, 1, 8, 14, 5, 0, 0, time.UTC), time.Date(2026, 1, 8, 14, 6, 0, 0, time.UTC)
	for _, suffix := range []string{"", "_UTC"} {
		names := []string{"manual", "scheduled-2026-01-08-14_05_00" + suffix, "scheduled-2026-01-08-14_06_00" + suffix}
		for i, at := range []time.Time{five, six} {
			if name, err := scheduledName(names, at); err != nil || name != names[i+1] {
				t.Errorf("suffix %q: %q, %v, want %q", suffix, name, err, names[i+1])
			}
		}
	}
	for name, names := range map[string][]string{
		"absent":         {"manual", "scheduled-2026-01-08-14_06_00_UTC"},
		"both spellings": {"scheduled-2026-01-08-14_05_00", "scheduled-2026-01-08-14_05_00_UTC"},
		"other suffix":   {"scheduled-2026-01-08-14_05_00_KST"},
	} {
		if got, err := scheduledName(names, five); err == nil {
			t.Errorf("%s: accepted %q", name, got)
		}
	}
}

// The right names do not settle the scenario while the prune counter lags.
func TestScheduleSettledWaitsForThePruneCounter(t *testing.T) {
	first := time.Date(2026, 1, 8, 14, 1, 0, 0, time.UTC)
	state := func(created, pruned int) snapschedule.Status {
		return snapschedule.Status{Path: "/backup", Schedule: "1m", Active: true, Start: first, Added: first, Retention: map[string]int{"n": 2},
			Created: created, Pruned: pruned, First: first, Last: first.Add(time.Duration(created-1) * time.Minute)}
	}
	names := []string{"scheduled-2026-01-08-14_02_00_UTC", "scheduled-2026-01-08-14_03_00_UTC"}
	for _, tc := range []struct {
		name             string
		pruned           int
		names            []string
		matched, settled bool
	}{
		{"counted", 1, names, true, true},
		{"stale counter", 0, names, true, false},
		{"counted with a wrong name", 1, []string{"scheduled-2026-01-08-14_01_00_UTC", names[1]}, false, false},
	} {
		got, err := expect.SnapshotRetention{Count: 2, History: []snapschedule.Status{state(2, 0)}}.Evaluate(
			snapschedule.SnapshotListing{FilesystemID: 1, Inode: 10, Status: state(3, tc.pruned), Names: tc.names})
		if err != nil || got.Matched != tc.matched || scheduleSettled(got) != tc.settled {
			t.Errorf("%s: %v settled=%t, %v", tc.name, got, scheduleSettled(got), err)
		}
	}
}
