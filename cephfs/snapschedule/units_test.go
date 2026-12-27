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
	"19.2.0": false, "20.2.6": false, "": false,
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
				fs := snapScheduleFilesystem(fake)
				testhelper.TestSetCephVersion(fs.Cluster(), version)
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
				fs := snapScheduleFilesystem(fake)
				testhelper.TestSetCephVersion(fs.Cluster(), version)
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
