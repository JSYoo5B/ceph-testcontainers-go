package snapschedule

import (
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

const listedPair = `{"before":7,"after":7,"names":["scheduled-2030-03-01-04_00_00_UTC","manual","scheduled-2030-03-01-02_00_00_UTC"]}`

// listedLease is a lease that took three snapshots and pruned one.
func listedLease(t *testing.T) (*fakeSnapSchedule, *Lease) {
	t.Helper()
	fake := newFakeSnapSchedule()
	lease, err := add(t.Context(), snapScheduleFilesystem(fake), Config{Path: "/", Repeat: "2h", Start: leaseSchedule.Start, Retention: map[string]int{"n": 2}})
	if err != nil {
		t.Fatal(err)
	}
	fake.report("/", "2h", map[string]any{"created_count": 3, "pruned_count": 1, "first": "2030-03-01T00:00:00", "last": "2030-03-01T04:00:00"})
	fake.listing = listedPair
	return fake, lease
}

func TestSnapshotListingKeepsTheScheduleStateOfItsNames(t *testing.T) {
	_, lease := listedLease(t)
	// The exported fields are copies: editing them retargets nothing.
	lease.Path, lease.Repeat, lease.Retention = "/other", "9h", map[string]int{"n": 9}
	got, err := lease.SnapshotListing(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s := got.Status
	if got.FilesystemID != 41 || got.Inode != 7 || s.Path != "/" || s.Schedule != "2h" || !s.Active || s.Created != 3 || s.Pruned != 1 ||
		!s.Last.Equal(time.Date(2030, 3, 1, 4, 0, 0, 0, time.UTC)) || !maps.Equal(s.Retention, map[string]int{"n": 2}) {
		t.Fatalf("listing = %+v", got)
	}
	if want := []string{"manual", "scheduled-2030-03-01-02_00_00_UTC", "scheduled-2030-03-01-04_00_00_UTC"}; !slices.Equal(got.Names, want) {
		t.Fatalf("names = %v, want %v", got.Names, want)
	}
}

func TestSnapshotListingRefusesAMovingSample(t *testing.T) {
	for name, fields := range map[string]map[string]any{
		"creation":     {"created_count": 4, "last": "2030-03-01T06:00:00"},
		"pruning":      {"pruned_count": 2},
		"deactivation": {"active": false},
		// The counters go back when the module loses its latest state.
		"counters back": {"created_count": 2, "last": "2030-03-01T02:00:00"},
		"time only":     {"last": "2030-03-01T04:00:01"},
	} {
		t.Run(name, func(t *testing.T) {
			fake, lease := listedLease(t)
			fake.onListing = func() { maps.Copy(fake.progress["/ 2h"], fields) }
			if got, err := lease.SnapshotListing(t.Context()); got != nil || !errors.Is(err, ceph.ErrSampleChanged) || errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("%+v, %v", got, err)
			}
			// The next listing is stable again.
			fake.onListing = nil
			if _, err := lease.SnapshotListing(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("retention", func(t *testing.T) {
		fake, lease := listedLease(t)
		fake.onListing = func() { fake.retention["/"] = map[string]int{"n": 3} }
		if _, err := lease.SnapshotListing(t.Context()); !errors.Is(err, ceph.ErrSampleChanged) {
			t.Fatal(err)
		}
	})
	t.Run("recreated directory", func(t *testing.T) {
		fake, lease := listedLease(t)
		fake.listing = `{"before":7,"after":8,"names":[]}`
		if _, err := lease.SnapshotListing(t.Context()); !errors.Is(err, ceph.ErrSampleChanged) {
			t.Fatal(err)
		}
	})
}

func TestSnapshotListingRefusesALostScope(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *fakeSnapSchedule, *Lease){
		"replaced filesystem": func(_ *testing.T, fake *fakeSnapSchedule, _ *Lease) { fake.fsID = 42 },
		"removed schedule": func(t *testing.T, fake *fakeSnapSchedule, _ *Lease) {
			fake.native(t, "fs snap-schedule remove / 2h")
		},
		"replaced schedule": func(t *testing.T, fake *fakeSnapSchedule, _ *Lease) {
			fake.native(t, "fs snap-schedule remove / 2h")
			fake.native(t, "fs snap-schedule add / 2h 2030-03-01T00:00:00")
		},
		// Status accepts another repeat, but its snapshots share the listing.
		"other repeat": func(t *testing.T, fake *fakeSnapSchedule, lease *Lease) {
			fake.native(t, "fs snap-schedule add / 3h 2030-03-01T00:00:00")
			if _, err := lease.Status(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		"other repeat during the listing": func(_ *testing.T, fake *fakeSnapSchedule, _ *Lease) {
			fake.onListing = func() { fake.apply([]string{"fs", "snap-schedule", "add", "/", "3h", "2030-03-01T00:00:00"}) }
		},
		"restored lease": func(t *testing.T, _ *fakeSnapSchedule, lease *Lease) {
			if err := lease.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		"unconfirmed lease": func(_ *testing.T, _ *fakeSnapSchedule, lease *Lease) { lease.start, lease.added = "", "" },
	} {
		t.Run(name, func(t *testing.T) {
			fake, lease := listedLease(t)
			change(t, fake, lease)
			if got, err := lease.SnapshotListing(t.Context()); got != nil || !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrSampleChanged) {
				t.Fatalf("%+v, %v", got, err)
			}
		})
	}
	if got, err := (*Lease)(nil).SnapshotListing(t.Context()); got != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil lease: %+v, %v", got, err)
	}
}

// A failed or incomplete read is neither a changed sample nor a lost scope,
// and never an empty listing.
func TestSnapshotListingReportsUnavailableEvidence(t *testing.T) {
	for name, change := range map[string]func(*fakeSnapSchedule){
		"no output":  func(f *fakeSnapSchedule) { f.listing = "" },
		"no names":   func(f *fakeSnapSchedule) { f.listing = `{"before":7,"after":7}` },
		"no inode":   func(f *fakeSnapSchedule) { f.listing = `{"names":[]}` },
		"no status":  func(f *fakeSnapSchedule) { f.refused["fs snap-schedule status"] = true },
		"no listing": func(f *fakeSnapSchedule) { f.refused["list-snapshots"] = true },
		"no status after": func(f *fakeSnapSchedule) {
			f.onListing = func() { f.lost["fs snap-schedule status"] = true }
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake, lease := listedLease(t)
			change(fake)
			if got, err := lease.SnapshotListing(t.Context()); got != nil || err == nil || errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrSampleChanged) {
				t.Fatalf("%+v, %v", got, err)
			}
		})
	}
}

// The module's row can lack its repeat or its snapshot times. That is an
// incomplete read, not a schedule that disappeared or took no snapshots, and
// Status keeps reporting what the module said.
func TestSnapshotListingRefusesAnIncompleteStatus(t *testing.T) {
	for name, fields := range map[string]map[string]any{
		"no repeat":                   {"schedule": nil},
		"no last time":                {"last": nil},
		"no first time":               {"first": nil},
		"times without a snapshot":    {"created_count": 0},
		"negative count of snapshots": {"created_count": -1},
		"negative count of prunings":  {"pruned_count": -1},
	} {
		for _, side := range []string{"before", "after"} {
			t.Run(name+" "+side, func(t *testing.T) {
				fake, lease := listedLease(t)
				change := func() { maps.Copy(fake.progress["/ 2h"], fields) }
				if side == "before" {
					change()
				} else {
					fake.onListing = change
				}
				if got, err := lease.SnapshotListing(t.Context()); got != nil || err == nil || errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrSampleChanged) {
					t.Fatalf("%+v, %v", got, err)
				}
			})
		}
	}
	fake, lease := listedLease(t)
	fake.report("/", "2h", map[string]any{"last": nil})
	if status, err := lease.Status(t.Context()); err != nil || status.Created != 3 || !status.Last.IsZero() {
		t.Fatalf("Status of the same row: %+v, %v", status, err)
	}
}
