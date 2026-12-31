package expect_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// A gateway counts a request, then restarts. The larger count of the new
// process supports no comparison with the old one.
func ExampleCounterIncrease_Evaluate() {
	sample := func(startedAt string, requests uint64) ceph.CounterSnapshot {
		kind := uint64(10) // an unsigned integer (2) that is a counter (8)
		return ceph.CounterSnapshot{Daemon: "rgw.a", ContainerID: "4f1c", StartedAt: startedAt, Group: "rgw", Rows: []ceph.CounterRow{
			{Values: map[string]ceph.CounterValue{"req": {Schema: ceph.CounterSchema{Type: &kind}, Integer: &requests}}},
		}}
	}
	before := sample("2026-11-04T09:00:00Z", 40)
	want := expect.CounterIncrease{Field: "req", Minimum: 1}
	for _, after := range []ceph.CounterSnapshot{sample("2026-11-04T09:00:00Z", 42), sample("2026-11-04T09:05:00Z", 55)} {
		result, err := want.Evaluate(before, after)
		if err != nil {
			panic(err) // invalid expectation or malformed snapshot: no verdict
		}
		fmt.Println(result.Matched, result.Comparable, result.Increase, result.Mismatches)
	}
	// Output:
	// true true 2 []
	// false false 0 [start: want 2026-11-04T09:00:00Z, observed 2026-11-04T09:05:00Z]
}

// An MDS that fails and returns in the same container keeps its name and
// container start time. Compare the rank assignment before the counters.
func ExampleCounterIncrease_Evaluate_mds() {
	sample := func(gid, listings uint64) cephfs.MDSCounterSnapshot {
		kind := uint64(5) // seconds (1) averaged over a count (4)
		return cephfs.MDSCounterSnapshot{FilesystemID: 1, Active: cephfs.MDSDaemonStatus{Name: "a", GID: gid}, CounterSnapshot: ceph.CounterSnapshot{
			Daemon: "mds.a", ContainerID: "9ab2", StartedAt: "2026-11-04T09:00:00Z", Group: "mds_server", Rows: []ceph.CounterRow{
				{Values: map[string]ceph.CounterValue{"req_readdir_latency": {Schema: ceph.CounterSchema{Type: &kind}, Average: &ceph.CounterAverage{Count: listings, Sum: "0.1"}}}},
			}}}
	}
	before := sample(4100, 3)
	for _, after := range []cephfs.MDSCounterSnapshot{sample(4100, 5), sample(4217, 5)} {
		if after.FilesystemID != before.FilesystemID || after.Active.Rank != before.Active.Rank || after.Active.GID != before.Active.GID {
			fmt.Println("another MDS assignment: take a new baseline")
			continue
		}
		result, err := expect.CounterIncrease{Field: "req_readdir_latency", Minimum: 1}.Evaluate(before.CounterSnapshot, after.CounterSnapshot)
		if err != nil {
			panic(err)
		}
		fmt.Println(result.Matched, result.Increase)
	}
	// Output:
	// true 2
	// another MDS assignment: take a new baseline
}
