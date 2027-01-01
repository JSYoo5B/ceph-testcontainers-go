package expect

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// PGResizeCondition selects how far a requested PG count must have come.
type PGResizeCondition string

// The conditions a PGResize can require.
const (
	// PGResizeRecorded requires the cluster to have recorded the request:
	// both native targets carry the count. The resize may still be running or
	// may already have converged.
	PGResizeRecorded PGResizeCondition = "recorded"
	// PGResizeConverged also requires the current, pending and placement PG
	// counts to carry the count and the pool to report exactly its PGs.
	PGResizeConverged PGResizeCondition = "converged"
)

// PGResize states how far a split or merge of one pool must have come in one
// ceph.Pool.PGs observation.
//
// FSID and the Name and ID of Pool pin the original pool. No other field of
// Pool is read, so the PoolAfter of an earlier observation can be used. PGs
// is the requested count and Condition selects what must have happened.
//
// Every native count is required in both OSDMap reads of the observation, so
// a pool that reaches the count between them does not match. PGResizeConverged
// also requires the reported PG IDs to be the complete set for the count,
// which PGs.Count does not check.
//
// A match describes the counts of this one observation. Whether the PGs are
// clean, whether data is visible and why a resize has stalled need separate
// checks. ceph.Pool.WaitForPGCount waits for convergence with its own reads.
type PGResize struct {
	FSID      string
	Pool      ceph.PoolState
	PGs       int
	Condition PGResizeCondition
}

// PGResizeReason names why a pool PG observation does not satisfy a
// PGResize.
type PGResizeReason string

// The reasons a PGResizeEvaluation reports.
const (
	// PGResizeFSID means that the observation belongs to another cluster.
	// Nothing else is compared.
	PGResizeFSID PGResizeReason = "fsid"
	// PGResizePool means that the observation belongs to another pool, such
	// as one recreated under the same name. Nothing else is compared.
	PGResizePool PGResizeReason = "pool"
	// PGResizeUnreported means that a native count is missing from at least
	// one OSDMap read, which is no evidence for any value.
	PGResizeUnreported PGResizeReason = "unreported"
	// PGResizeChanged means that a native count changed between the two
	// OSDMap reads. A new observation can settle it.
	PGResizeChanged PGResizeReason = "changed"
	// PGResizeOutstanding means that a native count has another value in both
	// OSDMap reads.
	PGResizeOutstanding PGResizeReason = "outstanding"
	// PGResizeReports means that the reported PG IDs are not the complete set
	// for the count.
	PGResizeReports PGResizeReason = "reports"
)

// PGResizeMismatch is one failed condition. Field is the native name of the
// compared count, such as "pg_num_pending", and empty for PGResizeFSID,
// PGResizePool and PGResizeReports. Want and Observed are the compared values
// as text, with both reads in Observed when they differ.
type PGResizeMismatch struct {
	Reason         PGResizeReason
	Field          string
	Want, Observed string
}

// String names the field, the reason and the compared values.
func (m PGResizeMismatch) String() string {
	target := string(m.Reason)
	if m.Field != "" {
		target = m.Field + " " + target
	}
	return fmt.Sprintf("%s: want %s, observed %s", target, m.Want, m.Observed)
}

// PGResizeEvaluation is the result of evaluating one pool PG observation.
// Expectation and Observed are deep copies of what was evaluated. Mismatches
// list the identity first, then the targets, the current, pending and
// placement counts, and the reports. Matched means there are none.
type PGResizeEvaluation struct {
	Expectation PGResize
	Observed    ceph.PoolPGSnapshot
	Mismatches  []PGResizeMismatch
	Matched     bool
}

// String summarizes the expectation and at most eight mismatches.
func (e PGResizeEvaluation) String() string {
	var b strings.Builder
	x := e.Expectation
	fmt.Fprintf(&b, "pool %s want %d PGs %s in %d reported: ", poolText(x.Pool), x.PGs, x.Condition, len(e.Observed.PGs))
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one successful ceph.Pool.PGs observation against the
// expectation. It reads only its arguments: no query, wait or retry. A
// mismatch is a result; an error means no verdict. An expectation without a
// valid FSID, a pool name, a positive pool ID, a positive count or a known
// condition is ceph.ErrInvalidRequest. An observation without a valid FSID,
// whose pool reads disagree on name or ID, without a current PG count, with
// a negative count, or with a PG of another pool or an invalid or repeated
// PG ID is malformed. OSDMap epochs are not compared. The result shares no
// slice with its arguments.
//
//purpose:observation
func (e PGResize) Evaluate(observed ceph.PoolPGSnapshot) (PGResizeEvaluation, error) {
	if err := e.validate(); err != nil {
		return PGResizeEvaluation{}, err
	}
	malformed := func(err error) (PGResizeEvaluation, error) {
		return PGResizeEvaluation{}, fmt.Errorf("malformed pool PG observation: %w", err)
	}
	if _, err := observedPGs(observed); err != nil {
		return PGResizeEvaluation{}, err
	}
	otherCluster, err := fsidDiffers(e.FSID, observed.FSID)
	if err != nil {
		return malformed(err)
	}
	for _, pool := range []ceph.PoolState{observed.PoolBefore, observed.PoolAfter} {
		if pool.PGNum < 1 || min(pool.PGNumTarget, pool.PGPlacementNumTarget, pool.PGNumPending, pool.PGPlacementNum) < 0 {
			return malformed(errors.New("a pool read has no current PG count or a negative one"))
		}
	}
	seeds := make([]uint64, len(observed.PGs))
	for i, pg := range observed.PGs {
		// observedPGs parsed the ID. Another spelling of it could hide a
		// repeated PG.
		if id, _ := ceph.ParsePGID(string(pg.PGID)); id != pg.PGID {
			return malformed(fmt.Errorf("pg %q is not in canonical form", pg.PGID))
		}
		_, seed, _ := strings.Cut(string(pg.PGID), ".")
		if seeds[i], err = strconv.ParseUint(seed, 16, 64); err != nil {
			return malformed(err)
		}
	}

	r := PGResizeEvaluation{Expectation: e, Observed: clonePGs(observed)}
	before, after := observed.PoolBefore, observed.PoolAfter
	if otherCluster {
		r.add(PGResizeFSID, "", e.FSID, observed.FSID)
		return r, nil
	}
	if after.Name != e.Pool.Name || after.ID != e.Pool.ID {
		r.add(PGResizePool, "", poolText(e.Pool), poolText(after))
		return r, nil
	}
	r.checkCount("pg_num_target", before.PGNumTarget, after.PGNumTarget)
	r.checkCount("pg_placement_num_target", before.PGPlacementNumTarget, after.PGPlacementNumTarget)
	if e.Condition == PGResizeConverged {
		r.checkCount("pg_num", before.PGNum, after.PGNum)
		r.checkCount("pg_num_pending", before.PGNumPending, after.PGNumPending)
		r.checkCount("pg_placement_num", before.PGPlacementNum, after.PGPlacementNum)
		r.checkReports(seeds)
	}
	r.Matched = len(r.Mismatches) == 0
	return r, nil
}

func (r *PGResizeEvaluation) add(reason PGResizeReason, field, want, observed string) {
	r.Mismatches = append(r.Mismatches, PGResizeMismatch{Reason: reason, Field: field, Want: want, Observed: observed})
}

// checkCount compares one native count of both OSDMap reads. Ceph never
// reports zero for these fields; ceph.PoolState keeps zero for an omitted one.
func (r *PGResizeEvaluation) checkCount(field string, before, after int) {
	want, reads := strconv.Itoa(r.Expectation.PGs), fmt.Sprintf("%d -> %d", before, after)
	switch {
	case before == 0 || after == 0:
		r.add(PGResizeUnreported, field, want, reads)
	case before != after:
		r.add(PGResizeChanged, field, want, reads)
	case after != r.Expectation.PGs:
		r.add(PGResizeOutstanding, field, want, strconv.Itoa(after))
	}
}

// checkReports requires the distinct seeds to be 0 to PGs-1. That many
// distinct seeds, none outside the range, are the whole set.
func (r *PGResizeEvaluation) checkReports(seeds []uint64) {
	count := r.Expectation.PGs
	want := fmt.Sprintf("%d PGs from %d.0 to %d.%x", count, r.Expectation.Pool.ID, r.Expectation.Pool.ID, count-1)
	if len(seeds) != count {
		r.add(PGResizeReports, "", want, fmt.Sprintf("%d PGs", len(seeds)))
		return
	}
	if last := slices.Max(seeds); last >= uint64(count) {
		r.add(PGResizeReports, "", want, fmt.Sprintf("%d PGs up to %d.%x", len(seeds), r.Expectation.Pool.ID, last))
	}
}

func (e PGResize) validate() error {
	var problem string
	_, validFSID := nativeUUID(e.FSID)
	switch {
	case !validFSID:
		problem = "pins no valid FSID"
	case e.Pool.Name == "" || e.Pool.ID <= 0:
		problem = "pins no pool name and positive ID"
	case e.PGs < 1:
		problem = "wants no positive PG count"
	case e.Condition != PGResizeRecorded && e.Condition != PGResizeConverged:
		problem = fmt.Sprintf("wants unknown condition %q", e.Condition)
	default:
		return nil
	}
	return fmt.Errorf("%w: PG resize expectation %s", ceph.ErrInvalidRequest, problem)
}
