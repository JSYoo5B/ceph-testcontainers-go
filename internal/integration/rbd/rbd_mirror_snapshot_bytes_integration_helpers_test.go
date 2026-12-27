//go:build all || integration

package rbd_test

import "fmt"

// rbdMirrorSnapshotBytes is what a mirror status description reports about
// the bytes of completed snapshot copies. The pointers tell a missing field
// from a reported zero.
type rbdMirrorSnapshotBytes struct {
	// Last is the size of the last copy. Releases without
	// harness.CapabilityRBDMirrorLastSnapshotBytes do not report it.
	Last *int64 `json:"last_snapshot_bytes"`
	// Mean is the mean size of the last two copies, or of the only one.
	Mean *float64 `json:"bytes_per_snapshot"`
}

func (b rbdMirrorSnapshotBytes) String() string {
	last, mean := "missing", "missing"
	if b.Last != nil {
		last = fmt.Sprint(*b.Last)
	}
	if b.Mean != nil {
		mean = fmt.Sprintf("%.2f", *b.Mean)
	}
	return "last_snapshot_bytes=" + last + " bytes_per_snapshot=" + mean
}

// copied returns the size of the copy that completed after baseline, which
// was read when a single copy of first bytes had completed. With reportsLast
// the status must carry the size itself. Without it the size follows from the
// mean of the two copies, and a status that carries it contradicts the
// release's expectation.
func (b rbdMirrorSnapshotBytes) copied(baseline rbdMirrorSnapshotBytes, first int64, reportsLast bool) (int64, error) {
	if (b.Last != nil) != reportsLast {
		return 0, fmt.Errorf("status has %v; want last_snapshot_bytes reported=%t", b, reportsLast)
	}
	if reportsLast {
		return *b.Last, nil
	}
	if baseline.Last != nil || baseline.Mean == nil || *baseline.Mean != float64(first) {
		return 0, fmt.Errorf("baseline status has %v; want only a mean of %d bytes", baseline, first)
	}
	if b.Mean == nil {
		return 0, fmt.Errorf("status has %v; want a mean", b)
	}
	return int64(2**b.Mean) - first, nil
}
