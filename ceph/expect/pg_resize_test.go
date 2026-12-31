package expect

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func resizePool(count int) ceph.PoolState {
	return ceph.PoolState{ID: 7, Name: "tc-resize", PGNum: count, PGNumTarget: count, PGNumPending: count, PGPlacementNum: count, PGPlacementNumTarget: count}
}

func resizeSample(pool ceph.PoolState, ids ...ceph.PGID) ceph.PoolPGSnapshot {
	s := ceph.PoolPGSnapshot{FSID: healthFSID, PoolBefore: pool, PoolAfter: pool, OSDMapEpochBefore: 20, OSDMapEpochAfter: 23, PGReady: true}
	for _, id := range ids {
		s.PGs = append(s.PGs, ceph.PGState{PGID: id, State: "active+clean", Up: []int{0}, Acting: []int{0}})
	}
	return s
}

func TestPGResizeVerdicts(t *testing.T) {
	// A merge from two PGs to one that Ceph has recorded but not done.
	merging := resizePool(1)
	merging.PGNum, merging.PGNumPending = 2, 1
	pendingFirst := resizeSample(resizePool(1), "7.0")
	pendingFirst.PoolBefore.PGNumPending = 2
	late := resizeSample(resizePool(2), "7.0", "7.1")
	late.PoolBefore.PGNumTarget, late.PoolBefore.PGPlacementNumTarget = 1, 1
	noPending := resizeSample(resizePool(2), "7.0", "7.1")
	noPending.PoolAfter.PGNumPending = 0
	noTarget := resizeSample(resizePool(2), "7.0", "7.1")
	noTarget.PoolBefore.PGNumTarget, noTarget.PoolAfter.PGNumTarget = 0, 0
	replaced := resizeSample(resizePool(2))
	replaced.PoolBefore.ID, replaced.PoolAfter.ID = 8, 8
	foreign := resizeSample(resizePool(2), "7.0", "7.1")
	foreign.FSID = healthOther
	for _, tc := range []struct {
		name                string
		sample              ceph.PoolPGSnapshot
		count               int
		recorded, converged string
	}{
		{"converged in any row order", resizeSample(resizePool(2), "7.1", "7.0"), 2, "[]", "[]"},
		{"hexadecimal seeds", resizeSample(resizePool(11), "7.a", "7.0", "7.1", "7.2", "7.3", "7.4", "7.5", "7.6", "7.7", "7.8", "7.9"), 11, "[]", "[]"},
		{"recorded merge with both old PGs clean", resizeSample(merging, "7.0", "7.1"), 1, "[]",
			"[pg_num outstanding: want 1, observed 2 reports: want 1 PGs from 7.0 to 7.0, observed 2 PGs]"},
		{"report count matches before the policy", pendingFirst, 1, "[]", "[pg_num_pending changed: want 1, observed 2 -> 1]"},
		{"target reached in the second read", late, 2,
			"[pg_num_target changed: want 2, observed 1 -> 2 pg_placement_num_target changed: want 2, observed 1 -> 2]",
			"[pg_num_target changed: want 2, observed 1 -> 2 pg_placement_num_target changed: want 2, observed 1 -> 2]"},
		{"pending not reported", noPending, 2, "[]", "[pg_num_pending unreported: want 2, observed 2 -> 0]"},
		{"target not reported", noTarget, 2, "[pg_num_target unreported: want 2, observed 0 -> 0]", "[pg_num_target unreported: want 2, observed 0 -> 0]"},
		{"wrong seed with the right row count", resizeSample(resizePool(2), "7.0", "7.2"), 2, "[]",
			"[reports: want 2 PGs from 7.0 to 7.1, observed 2 PGs up to 7.2]"},
		{"no report", resizeSample(resizePool(2)), 2, "[]", "[reports: want 2 PGs from 7.0 to 7.1, observed 0 PGs]"},
		{"pool of the same name", replaced, 2, "[pool: want tc-resize/7, observed tc-resize/8]", "[pool: want tc-resize/7, observed tc-resize/8]"},
		{"other cluster", foreign, 2, "[fsid: want " + healthFSID + ", observed " + healthOther + "]", "[fsid: want " + healthFSID + ", observed " + healthOther + "]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for condition, want := range map[PGResizeCondition]string{PGResizeRecorded: tc.recorded, PGResizeConverged: tc.converged} {
				got, err := PGResize{FSID: healthFSID, Pool: resizePool(9), PGs: tc.count, Condition: condition}.Evaluate(tc.sample)
				if err != nil || fmt.Sprint(got.Mismatches) != want || got.Matched != (want == "[]") {
					t.Fatalf("%s: matched=%t %v\nwant %s, err=%v", condition, got.Matched, got.Mismatches, want, err)
				}
			}
		})
	}
	// The released count reads the rows alone.
	if got, err := (PGs{Count: 1}).Evaluate(pendingFirst); err != nil || !got.Matched {
		t.Fatalf("PGs.Count: %v %v", got, err)
	}
}

func TestPGResizeRefusesInputWithoutAVerdict(t *testing.T) {
	valid := PGResize{FSID: healthFSID, Pool: resizePool(2), PGs: 2, Condition: PGResizeRecorded}
	for name, damage := range map[string]func(*PGResize){
		"fsid":      func(e *PGResize) { e.FSID = "" },
		"pool name": func(e *PGResize) { e.Pool.Name = "" },
		"pool id":   func(e *PGResize) { e.Pool.ID = 0 },
		"count":     func(e *PGResize) { e.PGs = 0 },
		"condition": func(e *PGResize) { e.Condition = "" },
	} {
		t.Run("expectation "+name, func(t *testing.T) {
			e := valid
			damage(&e)
			if got, err := e.Evaluate(resizeSample(resizePool(2), "7.0", "7.1")); !errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
	for name, damage := range map[string]func(*ceph.PoolPGSnapshot){
		"fsid":            func(s *ceph.PoolPGSnapshot) { s.FSID = "" },
		"pool reads":      func(s *ceph.PoolPGSnapshot) { s.PoolBefore.ID = 8 },
		"no pg_num":       func(s *ceph.PoolPGSnapshot) { s.PoolAfter.PGNum = 0 },
		"negative target": func(s *ceph.PoolPGSnapshot) { s.PoolAfter.PGNumTarget = -1 },
		"duplicate PG":    func(s *ceph.PoolPGSnapshot) { s.PGs[1].PGID = "7.0" },
		"foreign PG":      func(s *ceph.PoolPGSnapshot) { s.PGs[1].PGID = "8.1" },
		"respelled PG":    func(s *ceph.PoolPGSnapshot) { s.PGs[1].PGID = "7.00" },
	} {
		t.Run("observation "+name, func(t *testing.T) {
			s := resizeSample(resizePool(2), "7.0", "7.1")
			damage(&s)
			if got, err := valid.Evaluate(s); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
	s := resizeSample(resizePool(2), "7.0", "7.1")
	got, err := valid.Evaluate(s)
	s.PGs[0].Acting[0], s.PGs[1].PGID = 5, "7.9"
	if err != nil || got.Observed.PGs[0].Acting[0] != 0 || !slices.ContainsFunc(got.Observed.PGs, func(pg ceph.PGState) bool { return pg.PGID == "7.1" }) {
		t.Fatalf("the result shares caller data: %+v %v", got, err)
	}
}
