package integration_test

import (
	"slices"
	"strings"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// heldRecoveryFor is how long recovery must make no progress to count as held.
// OSDs report PG statistics every 5 seconds. Recovery that is not held lowers
// the number of missing objects in nearly every report, even where mClock
// needs most of a minute for the objects of the test.
const heldRecoveryFor = 15 * time.Second

// recoveryHold tells held recovery from recovery that is under way. The PG
// state alone does not: norecover and nobackfill stop recovery work but not
// its reservation, so a PG that got one reports recovering and only the others
// wait. Up to 17.2.5 the mClock defaults let every PG of the test have one.
type recoveryHold struct {
	since   time.Time
	missing int64
}

// observe takes the number of objects that PGs still miss, zero for a sample
// that shows no held PG, and reports whether that number has not dropped for
// heldRecoveryFor.
func (h *recoveryHold) observe(at time.Time, missing int64) bool {
	if missing == 0 {
		*h = recoveryHold{}
		return false
	}
	if h.since.IsZero() || missing < h.missing {
		h.since = at
	}
	h.missing = missing
	return at.Sub(h.since) >= heldRecoveryFor
}

// heldObjects counts the objects that active PGs miss while they wait for
// recovery or have its reservation.
func heldObjects(pgs []ceph.PGState) int64 {
	var missing int64
	for _, pg := range pgs {
		states := strings.Split(pg.State, "+")
		if slices.Contains(states, "active") && slices.ContainsFunc(states, func(s string) bool {
			return s == "recovery_wait" || s == "backfill_wait" || s == "recovering"
		}) {
			missing += pg.Stats.ObjectsDegraded + pg.Stats.ObjectsMisplaced
		}
	}
	return missing
}

func pgStates(pgs []ceph.PGState) map[string]int {
	states := map[string]int{}
	for _, pg := range pgs {
		states[pg.State]++
	}
	return states
}
