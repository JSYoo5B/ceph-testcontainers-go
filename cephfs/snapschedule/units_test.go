package snapschedule

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

// The releases on both sides of each change of the module's letters.
var letterReleases = map[string]bool{
	"17.2.0": true, "17.2.7": true, "17.2.8": false, "17.2.9": false,
	"18.2.0": true, "18.2.2": true, "18.2.4": false, "18.2.8": false,
	"19.2.0": false, "20.2.6": false,
}

// m is minutes and M is months in Repeat, Retention and Status on every
// release, whatever letters the module takes and reports.
func TestPeriodLettersKeepTheirMeaning(t *testing.T) {
	for version, swapped := range letterReleases {
		for repeat, native := range map[string]string{"15m": "15M", "2h": "2h", "1d": "1d", "1w": "1w"} {
			t.Run(version+"/"+repeat, func(t *testing.T) {
				if !swapped {
					native = repeat
				}
				fake := newFakeSnapSchedule()
				fake.mgrRelease = version
				fs := snapScheduleFilesystem(fake)
				retention := map[string]int{"m": 5, "M": 7, "h": 3, "n": 9}
				want := maps.Clone(retention)
				if swapped {
					want["m"], want["M"] = retention["M"], retention["m"]
				}
				lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: repeat, Retention: retention})
				if err != nil {
					t.Fatal(err)
				}
				if fake.schedules[0].repeat != native || !maps.Equal(fake.retention["/"], want) {
					t.Fatalf("the module got repeat %s and retention %v, want %s and %v", fake.schedules[0].repeat, fake.retention["/"], native, want)
				}
				status, err := lease.Status(t.Context())
				if err != nil || status.Schedule != repeat || !maps.Equal(status.Retention, retention) || !strings.Contains(string(status.Raw), `"schedule":"`+native+`"`) {
					t.Fatalf("status %+v raw %s, %v", status, status.Raw, err)
				}
				if err := lease.Restore(t.Context()); err != nil {
					t.Fatal(err)
				}
				if state := fake.state(); state != "" {
					t.Fatalf("after Restore: %s", state)
				}
			})
		}
	}
}

// The module of the older releases has no repeat in months or years; the
// refusal comes before any change.
func TestRepeatWithoutANativeUnit(t *testing.T) {
	for version, swapped := range letterReleases {
		for _, repeat := range []string{"1M", "2y"} {
			t.Run(version+"/"+repeat, func(t *testing.T) {
				fake := newFakeSnapSchedule()
				fake.mgrRelease = version
				fs := snapScheduleFilesystem(fake)
				lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: repeat})
				if !swapped {
					if err != nil || fake.schedules[0].repeat != repeat {
						t.Fatalf("schedules %v, %v", fake.schedules, err)
					}
					return
				}
				var refusal *ceph.OperationError
				if lease != nil || !errors.Is(err, ceph.ErrUnsupported) || !errors.As(err, &refusal) || refusal.Version != version || fake.state() != "" {
					t.Fatalf("lease %v, state %q, %v", lease, fake.state(), err)
				}
				// The refusal reserves nothing: the directory takes a schedule.
				if _, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1h"}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// The release of the active MGR decides, not the one that the cluster started
// with.
func TestLettersFollowTheActiveMGR(t *testing.T) {
	for name, tc := range map[string]struct{ start, active, sent string }{
		"upgraded":   {"18.2.2", "18.2.8", "1m"},
		"downgraded": {"18.2.8", "18.2.2", "1M"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeSnapSchedule()
			fake.mgrRelease = tc.active
			fs := snapScheduleFilesystem(fake)
			testhelper.TestSetCephVersion(fs.Cluster(), tc.start)
			lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1m"})
			if err != nil || fake.schedules[0].repeat != tc.sent {
				t.Fatalf("sent %v, want %s: %v", fake.schedules, tc.sent, err)
			}
			if status, err := lease.Status(t.Context()); err != nil || status.Schedule != "1m" {
				t.Fatalf("status %+v, %v", status, err)
			}
		})
	}
	// A refused repeat names the MGR that lacks it.
	fake := newFakeSnapSchedule()
	fake.mgrRelease = "17.2.7"
	fs := snapScheduleFilesystem(fake)
	testhelper.TestSetCephVersion(fs.Cluster(), "17.2.8")
	var refusal *ceph.OperationError
	if _, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1M"}); !errors.As(err, &refusal) || refusal.Kind != ceph.ErrUnsupported || refusal.Target != "active MGR" || refusal.Version != "17.2.7" {
		t.Fatalf("refusal = %v", err)
	}
}

// The MGR changes while a lease exists, before Restore or during any of its
// commands. The module keeps the letters that Add sent, and nothing that the
// lease added stays behind.
func TestRestoreFollowsAMGRChange(t *testing.T) {
	for _, release := range []struct{ before, after string }{{"18.2.2", "18.2.8"}, {"18.2.8", "18.2.2"}} {
		for _, schedule := range []Config{
			{Path: "/", Repeat: "1m"},
			{Path: "/", Repeat: "15m", Retention: map[string]int{"M": 3}},
			{Path: "/", Repeat: "1h", Retention: map[string]int{"M": 3}},
			{Path: "/", Repeat: "1h", Retention: map[string]int{"m": 3}},
			{Path: "/", Repeat: "1h", Retention: map[string]int{"m": 5, "M": 3, "d": 2}},
		} {
			for _, at := range []string{"", "fs dump", "fs snap-schedule status", "fs snap-schedule retention remove", "fs snap-schedule remove"} {
				t.Run(fmt.Sprintf("%s/%s/%v/%q", release.after, schedule.Repeat, schedule.Retention, at), func(t *testing.T) {
					fake := newFakeSnapSchedule()
					fake.mgrRelease, fake.nextRelease = release.before, release.after
					lease, err := add(t.Context(), snapScheduleFilesystem(fake), schedule)
					if err != nil {
						t.Fatal(err)
					}
					if fake.failoverAt = at; at == "" {
						fake.mgrRelease = release.after
					}
					// A lost reply leaves the rest to a retry.
					fake.lost["fs snap-schedule remove"] = true
					if err := lease.Restore(t.Context()); err == nil {
						t.Fatal("the lost reply was taken for a removal")
					}
					if err := lease.Restore(t.Context()); err != nil || fake.state() != "" {
						t.Fatalf("after Restore: %q, %v", fake.state(), err)
					}
				})
			}
		}
	}
}

// After an MGR change, Status translates the stored labels by the release of the
// active MGR, still of the lease's own schedule. This shows no interval.
func TestStatusTranslatesTheStoredLabels(t *testing.T) {
	fake := newFakeSnapSchedule()
	fake.mgrRelease = "18.2.2"
	lease, err := add(t.Context(), snapScheduleFilesystem(fake), Config{Path: "/", Repeat: "1m", Retention: map[string]int{"M": 3}})
	if err != nil {
		t.Fatal(err)
	}
	fake.mgrRelease = "18.2.8"
	status, err := lease.Status(t.Context())
	if err != nil || status.Schedule != "1M" || !maps.Equal(status.Retention, map[string]int{"m": 3}) {
		t.Fatalf("status %+v, %v", status, err)
	}
	if _, err := lease.watchRead(t.Context()); err != nil {
		t.Fatalf("a watch lost the schedule: %v", err)
	}
	if _, err := lease.soleStatus(t.Context()); err != nil {
		t.Fatalf("a listing lost the schedule: %v", err)
	}
}

// Without the release no letter is sent, and nothing changes.
func TestUnreadableMGRReleaseSendsNothing(t *testing.T) {
	fake := newFakeSnapSchedule()
	fake.mgrRelease = ""
	fs := snapScheduleFilesystem(fake)
	testhelper.TestSetCephVersion(fs.Cluster(), "18.2.8")
	if lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1m"}); lease != nil || err == nil || fake.state() != "" {
		t.Fatalf("lease %v, state %q, %v", lease, fake.state(), err)
	}
	fake.mgrRelease = "18.2.8"
	lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1m", Retention: map[string]int{"m": 5}})
	if err != nil {
		t.Fatal(err)
	}
	fake.mgrRelease = ""
	if _, err := lease.Status(t.Context()); err == nil {
		t.Fatal("Status guessed the letters")
	}
	// Restore removes what Add sent and needs no release.
	if err := lease.Restore(t.Context()); err != nil || fake.state() != "" {
		t.Fatalf("after Restore: %q, %v", fake.state(), err)
	}
}

// Only the letters m and M need the release, so the status of another schedule
// costs no further command.
func TestStatusReadsTheReleaseOnlyForSwappedLetters(t *testing.T) {
	fake := newFakeSnapSchedule()
	fs := snapScheduleFilesystem(fake)
	lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1h", Retention: map[string]int{"d": 2}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lease.Status(t.Context()); err != nil || fake.releaseReads != 1 {
		t.Fatalf("%d release reads, want the one of Add: %v", fake.releaseReads, err)
	}
}

// A failover during the checks of Add reaches the letter that is sent.
func TestAddFollowsAFailoverDuringItsChecks(t *testing.T) {
	for _, at := range []string{"mgr module ls", "config get mgr", "fs snap-schedule status"} {
		for _, tc := range []struct{ before, after, sent string }{{"18.2.2", "18.2.8", "1m"}, {"18.2.8", "18.2.2", "1M"}} {
			t.Run(at+"/"+tc.after, func(t *testing.T) {
				fake := newFakeSnapSchedule()
				fake.mgrRelease, fake.nextRelease, fake.failoverAt = tc.before, tc.after, at
				lease, err := add(t.Context(), snapScheduleFilesystem(fake), Config{Path: "/", Repeat: "1m"})
				if err != nil || fake.failoverAt != "" || fake.schedules[0].repeat != tc.sent {
					t.Fatalf("stored %v, want %s: %v", fake.schedules, tc.sent, err)
				}
				if err := lease.Restore(t.Context()); err != nil || fake.state() != "" {
					t.Fatalf("after Restore: %q, %v", fake.state(), err)
				}
			})
		}
	}
	// A repeat that the new MGR lacks is refused and reserves nothing.
	fake := newFakeSnapSchedule()
	fake.nextRelease, fake.failoverAt = "18.2.2", "mgr module ls"
	fs := snapScheduleFilesystem(fake)
	if lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1M"}); lease != nil || !errors.Is(err, ceph.ErrUnsupported) || fake.state() != "" {
		t.Fatalf("lease %v, state %q, %v", lease, fake.state(), err)
	}
	if _, err := add(t.Context(), fs, Config{Path: "/", Repeat: "1h"}); err != nil {
		t.Fatal(err)
	}
}

// Nothing can rule out a failover between the last read and a command. Add then
// reports the other unit, and Restore removes exactly what was sent.
func TestAddReportsAFailoverAtItsCommands(t *testing.T) {
	for _, release := range []struct{ before, after string }{{"18.2.2", "18.2.8"}, {"18.2.8", "18.2.2"}} {
		for _, schedule := range []Config{
			{Path: "/", Repeat: "1m"},
			{Path: "/", Repeat: "1h", Retention: map[string]int{"M": 3}},
			{Path: "/", Repeat: "1h", Retention: map[string]int{"m": 5, "M": 3}},
		} {
			for _, at := range []string{"tell mgr version", "fs snap-schedule add", "fs snap-schedule retention add"} {
				if at != "tell mgr version" && at != "fs snap-schedule add" && schedule.Retention == nil {
					continue
				}
				if at == "fs snap-schedule add" && schedule.Retention != nil {
					continue // The rules are then sent in the letters of the new MGR.
				}
				t.Run(fmt.Sprintf("%s/%s/%v/%s", release.after, schedule.Repeat, schedule.Retention, at), func(t *testing.T) {
					fake := newFakeSnapSchedule()
					fake.mgrRelease, fake.nextRelease, fake.failoverAt = release.before, release.after, at
					if schedule.Retention != nil && at == "tell mgr version" {
						// The first read precedes the unambiguous repeat.
						fake.failoverSkip = 1
					}
					lease, err := add(t.Context(), snapScheduleFilesystem(fake), schedule)
					if lease == nil || err == nil {
						t.Fatalf("lease %v, state %q, %v", lease, fake.state(), err)
					}
					if err := lease.Restore(t.Context()); err != nil || fake.state() != "" {
						t.Fatalf("after Restore: %q, %v", fake.state(), err)
					}
				})
			}
		}
	}
}
