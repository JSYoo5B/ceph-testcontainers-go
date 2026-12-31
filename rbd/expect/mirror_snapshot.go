package expect

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// MirrorSnapshot states what a test expects of the destination's copy of one
// source mirror snapshot in one mirror.SnapshotCopy observation.
//
// Checkpoint selects the source snapshot and its image pair, as
// mirror.Container.SnapshotCheckpoint returned it. Complete true requires the
// copy to be reported complete, and false requires it to be reported
// incomplete; an unreported flag satisfies neither. LocalID, when set, pins the
// destination snapshot that an earlier observation found, so another copy of
// the same checkpoint does not match. A receiver restart alone does not change
// it.
//
// A match proves only that the copy is reported complete or incomplete. It
// proves neither the destination's bytes nor that a promotion is safe.
type MirrorSnapshot struct {
	Checkpoint mirror.SnapshotCheckpoint
	Complete   bool
	LocalID    uint64
}

// MirrorSnapshotMismatchReason names why an observation does not satisfy a
// MirrorSnapshot expectation.
type MirrorSnapshotMismatchReason string

// The reasons a MirrorSnapshotEvaluation reports. At most one applies.
const (
	// MirrorSnapshotMismatchCheckpoint: the observation is about another source
	// snapshot, or about another image pair, as after an image of the same name
	// was created.
	MirrorSnapshotMismatchCheckpoint MirrorSnapshotMismatchReason = "checkpoint"
	// MirrorSnapshotMismatchMissing: the destination lists no copy. It does not
	// tell a copy that never started from one that was completed and removed.
	MirrorSnapshotMismatchMissing MirrorSnapshotMismatchReason = "missing"
	// MirrorSnapshotMismatchCopy: the copy is not the pinned one.
	MirrorSnapshotMismatchCopy MirrorSnapshotMismatchReason = "copy"
	// MirrorSnapshotMismatchEvidence: the listing does not settle the question:
	// the copy lacks its completion flag, or no copy was found among snapshots
	// that the listing did not identify.
	MirrorSnapshotMismatchEvidence MirrorSnapshotMismatchReason = "evidence"
	// MirrorSnapshotMismatchIncomplete: the copy is reported incomplete and the
	// expectation wants it complete.
	MirrorSnapshotMismatchIncomplete MirrorSnapshotMismatchReason = "incomplete"
	// MirrorSnapshotMismatchComplete: the copy is reported complete and the
	// expectation wants it incomplete.
	MirrorSnapshotMismatchComplete MirrorSnapshotMismatchReason = "complete"
)

// MirrorSnapshotMismatch is the reason an observation does not satisfy an
// expectation. SnapshotID is the expected source snapshot. Want and Observed
// are the compared values as text: the identity fields that differ for
// MirrorSnapshotMismatchCheckpoint, destination snapshot IDs for
// MirrorSnapshotMismatchCopy, and the state of the copy otherwise.
type MirrorSnapshotMismatch struct {
	Reason         MirrorSnapshotMismatchReason
	SnapshotID     uint64
	Want, Observed string
}

// String names the reason, the source snapshot and the evaluated values.
func (m MirrorSnapshotMismatch) String() string {
	return fmt.Sprintf("%s of source snapshot %d: want %s, observed %s", m.Reason, m.SnapshotID, m.Want, m.Observed)
}

// MirrorSnapshotEvaluation is the result of evaluating one observation.
// Expectation and Observed are copies of what was evaluated; Matched means
// there are no Mismatches.
type MirrorSnapshotEvaluation struct {
	Expectation MirrorSnapshot
	Observed    mirror.SnapshotCopy
	Mismatches  []MirrorSnapshotMismatch
	Matched     bool
}

// String summarizes the expectation and its mismatch.
func (e MirrorSnapshotEvaluation) String() string {
	var b strings.Builder
	c := e.Expectation.Checkpoint
	fmt.Fprintf(&b, "mirror snapshot %s/%s:%s/%s@%d want %s", c.Pool, c.SourceNamespace, c.DestinationNamespace, c.Name, c.SnapshotID, completionText(e.Expectation.Complete))
	if e.Expectation.LocalID != 0 {
		fmt.Fprintf(&b, " copy=%d", e.Expectation.LocalID)
	}
	b.WriteString(": ")
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one mirror.SnapshotCopy observation against the
// expectation. It reads only its arguments: no query, wait or retry. A
// mismatch is a result; an error means no verdict. A Checkpoint without its
// pool, name, image identities, source mirror UUID or snapshot ID is
// ceph.ErrInvalidRequest. An observation whose own checkpoint lacks one of
// them, or that reports completion without a copy, is a malformed observation,
// never a mismatch. The result shares no pointer with its arguments.
//
//purpose:observation
func (e MirrorSnapshot) Evaluate(observed mirror.SnapshotCopy) (MirrorSnapshotEvaluation, error) {
	if !identifiedCheckpoint(e.Checkpoint) {
		return MirrorSnapshotEvaluation{}, fmt.Errorf("%w: mirror snapshot expectation needs a checkpoint with every identity", ceph.ErrInvalidRequest)
	}
	switch {
	case !identifiedCheckpoint(observed.Checkpoint):
		return MirrorSnapshotEvaluation{}, fmt.Errorf("malformed mirror snapshot observation: its checkpoint lacks an identity")
	case observed.LocalID == 0 && observed.Complete != nil:
		return MirrorSnapshotEvaluation{}, fmt.Errorf("malformed mirror snapshot observation: completion without a copy")
	case observed.Unresolved < 0:
		return MirrorSnapshotEvaluation{}, fmt.Errorf("malformed mirror snapshot observation: negative unresolved count")
	}
	if observed.Complete != nil {
		complete := *observed.Complete
		observed.Complete = &complete
	}
	result := MirrorSnapshotEvaluation{Expectation: e, Observed: observed}
	if reason, want, got := e.compare(observed); reason != "" {
		result.Mismatches = []MirrorSnapshotMismatch{{Reason: reason, SnapshotID: e.Checkpoint.SnapshotID, Want: want, Observed: got}}
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func (e MirrorSnapshot) compare(observed mirror.SnapshotCopy) (reason MirrorSnapshotMismatchReason, want, got string) {
	want = completionText(e.Complete)
	switch {
	case observed.Checkpoint != e.Checkpoint:
		want, got = checkpointDifference(e.Checkpoint, observed.Checkpoint)
		return MirrorSnapshotMismatchCheckpoint, want, got
	case observed.LocalID == 0 && observed.Unresolved != 0:
		return MirrorSnapshotMismatchEvidence, want, fmt.Sprintf("no copy and %d unidentified mirror snapshots", observed.Unresolved)
	case observed.LocalID == 0:
		return MirrorSnapshotMismatchMissing, want, "no copy"
	case e.LocalID != 0 && observed.LocalID != e.LocalID:
		return MirrorSnapshotMismatchCopy, strconv.FormatUint(e.LocalID, 10), strconv.FormatUint(observed.LocalID, 10)
	case observed.Complete == nil:
		return MirrorSnapshotMismatchEvidence, want, "no completion flag"
	case e.Complete && !*observed.Complete:
		return MirrorSnapshotMismatchIncomplete, want, completionText(false)
	case !e.Complete && *observed.Complete:
		return MirrorSnapshotMismatchComplete, want, completionText(true)
	}
	return "", "", ""
}

func identifiedCheckpoint(c mirror.SnapshotCheckpoint) bool {
	return c.Pool != "" && c.Name != "" && c.GlobalID != "" && c.SourceImageID != "" && c.DestinationImageID != "" && c.SourceMirrorUUID != "" && c.SnapshotID != 0
}

// checkpointDifference names only the identity fields that differ.
func checkpointDifference(want, got mirror.SnapshotCheckpoint) (string, string) {
	var wants, gots []string
	for _, field := range []struct{ name, want, got string }{
		{"pool", want.Pool, got.Pool},
		{"source-namespace", want.SourceNamespace, got.SourceNamespace},
		{"destination-namespace", want.DestinationNamespace, got.DestinationNamespace},
		{"name", want.Name, got.Name},
		{"global-id", want.GlobalID, got.GlobalID},
		{"source-image", want.SourceImageID, got.SourceImageID},
		{"destination-image", want.DestinationImageID, got.DestinationImageID},
		{"source-mirror-uuid", want.SourceMirrorUUID, got.SourceMirrorUUID},
		{"snapshot", strconv.FormatUint(want.SnapshotID, 10), strconv.FormatUint(got.SnapshotID, 10)},
	} {
		if field.want != field.got {
			wants = append(wants, field.name+"="+expectfmt.QuoteEmpty(field.want))
			gots = append(gots, field.name+"="+expectfmt.QuoteEmpty(field.got))
		}
	}
	return strings.Join(wants, " "), strings.Join(gots, " ")
}

func completionText(complete bool) string {
	if complete {
		return "complete"
	}
	return "incomplete"
}
