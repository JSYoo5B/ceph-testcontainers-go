package snapschedule

import (
	"errors"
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

// The MGR changes while a lease exists. Restore sends the letters of the MGR
// that takes its commands.
func TestRestoreFollowsAMGRChange(t *testing.T) {
	fake := newFakeSnapSchedule()
	fs := snapScheduleFilesystem(fake)
	lease, err := add(t.Context(), fs, Config{Path: "/", Repeat: "15m", Retention: map[string]int{"M": 3}})
	if err != nil {
		t.Fatal(err)
	}
	// The older module reads the stored letters with its own meaning.
	fake.mgrRelease = "18.2.2"
	fake.schedules[0].repeat, fake.retention["/"] = "15M", map[string]int{"m": 3}
	if err := lease.Restore(t.Context()); err != nil || fake.state() != "" {
		t.Fatalf("after Restore: %q, %v", fake.state(), err)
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
	before := fake.state()
	fake.mgrRelease = ""
	if err := lease.Restore(t.Context()); err == nil || fake.state() != before {
		t.Fatalf("Restore changed %q to %q: %v", before, fake.state(), err)
	}
	if _, err := lease.Status(t.Context()); err == nil {
		t.Fatal("Status guessed the letters")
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

// Nothing can rule out a failover between the last read and the command. The
// schedule that the new MGR then stores has another unit, and Restore does not
// report it gone.
func TestRestoreRefusesAScheduleOfAFailoverAtTheAdd(t *testing.T) {
	fake := newFakeSnapSchedule()
	fake.mgrRelease, fake.nextRelease, fake.failoverAt = "18.2.2", "18.2.8", "tell mgr version"
	lease, err := add(t.Context(), snapScheduleFilesystem(fake), Config{Path: "/", Repeat: "1m"})
	if lease == nil || !errors.Is(err, ceph.ErrInvalidRequest) || fake.schedules[0].repeat != "1M" {
		t.Fatalf("lease %v, schedules %v, %v", lease, fake.schedules, err)
	}
	if err := lease.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || len(fake.schedules) != 1 {
		t.Fatalf("Restore = %v with %v", err, fake.schedules)
	}
	fake.schedules = nil
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatalf("Restore after the removal: %v", err)
	}
}
