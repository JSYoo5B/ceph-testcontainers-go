package expect_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
)

// Ceph has recorded a merge to one PG, but both old PGs are still there and
// clean.
func ExamplePGResize_Evaluate() {
	const fsid = "44444444-4444-4444-8444-444444444444"
	clean := func(id ceph.PGID) ceph.PGState {
		return ceph.PGState{PGID: id, State: "active+clean", Up: []int{0}, Acting: []int{0}}
	}
	pool := ceph.PoolState{ID: 7, Name: "orders", PGNum: 2, PGNumTarget: 2, PGNumPending: 2, PGPlacementNum: 2, PGPlacementNumTarget: 2}
	baseline := ceph.PoolPGSnapshot{FSID: fsid, PoolBefore: pool, PoolAfter: pool, PGs: []ceph.PGState{clean("7.0"), clean("7.1")}}
	// ... the controller under test requests one PG and reports completion ...
	pool.PGNumTarget, pool.PGPlacementNumTarget, pool.PGPlacementNum = 1, 1, 1
	observed := ceph.PoolPGSnapshot{FSID: fsid, PoolBefore: pool, PoolAfter: pool, PGs: baseline.PGs}

	for _, condition := range []expect.PGResizeCondition{expect.PGResizeRecorded, expect.PGResizeConverged} {
		want := expect.PGResize{FSID: baseline.FSID, Pool: baseline.PoolAfter, PGs: 1, Condition: condition}
		result, err := want.Evaluate(observed)
		if err != nil {
			panic(err) // invalid expectation or malformed observation: no verdict
		}
		fmt.Println(condition, result.Matched)
		for _, m := range result.Mismatches {
			fmt.Println(m)
		}
	}
	// Output:
	// recorded true
	// converged false
	// pg_num outstanding: want 1, observed 2
	// pg_num_pending outstanding: want 1, observed 2
	// reports: want 1 PGs from 7.0 to 7.0, observed 2 PGs
}
