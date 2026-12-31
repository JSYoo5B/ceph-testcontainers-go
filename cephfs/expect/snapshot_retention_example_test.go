package expect_test

import (
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
)

// Counting the snapshots is not enough: two are left here when the wrong one
// was pruned. The test keeps every state that it read. It skipped the third
// and fourth snapshots, so the names have no verdict until the sixth.
func ExampleSnapshotRetention_Evaluate() {
	minute := func(n int) time.Time { return time.Date(2026, 1, 8, 14, n, 0, 0, time.UTC) }
	state := func(created int) snapschedule.Status { // from an event of Lease.Watch
		return snapschedule.Status{Path: "/backup", Schedule: "1m", Active: true, Start: minute(0), Added: minute(0),
			Retention: map[string]int{"n": 2}, Created: created, Pruned: created - 2, First: minute(1), Last: minute(created)}
	}
	listing := func(created int, names ...string) snapschedule.SnapshotListing { // from Lease.SnapshotListing
		return snapschedule.SnapshotListing{FilesystemID: 1, Inode: 1099511627776, Status: state(created), Names: names}
	}
	want := expect.SnapshotRetention{Count: 2, History: []snapschedule.Status{state(2), state(5)}}
	for _, observed := range []snapschedule.SnapshotListing{
		listing(5, "manual", "scheduled-2026-01-08-14_04_00_UTC", "scheduled-2026-01-08-14_05_00_UTC"),
		listing(6, "manual", "scheduled-2026-01-08-14_04_00_UTC", "scheduled-2026-01-08-14_06_00_UTC"),
		listing(6, "manual", "scheduled-2026-01-08-14_05_00_UTC", "scheduled-2026-01-08-14_06_00_UTC"),
	} {
		result, err := want.Evaluate(observed)
		if err != nil {
			panic(err) // invalid expectation or malformed input: no verdict
		}
		fmt.Println("matched:", result.Matched)
		for _, mismatch := range result.Mismatches {
			fmt.Println(" ", mismatch)
		}
	}
	// Output:
	// matched: false
	//   insufficient-history: want the times of the newest 2 snapshots, observed created 5 with known times of [2 5]
	// matched: false
	//   scheduled-2026-01-08-14_05_00_UTC missing
	//   scheduled-2026-01-08-14_04_00_UTC extra
	// matched: true
}
