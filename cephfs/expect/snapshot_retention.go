package expect

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// SnapshotRetention states that a snapshot schedule must keep exactly its
// newest Count snapshots in one snapschedule.SnapshotListing. The directory's
// only retention rule must be n=Count.
//
// History are earlier states of the same schedule, oldest first, which the
// test collected from Lease.Watch or Lease.Status. The module reports only the
// time of its last snapshot, so the evaluation learns the time of a snapshot
// from a state in which that snapshot was the last one. The listing's own
// status counts as the newest state. A test that polls can skip snapshots: from
// Created 2 to 5, only the time of the fifth is known, and Count 2 has no
// verdict until the sixth. Pass every state that was read. States that add no
// snapshot, such as one after a pruning, do no harm.
//
// The evaluation compares names that spell a UTC time as the module does,
// "scheduled-2006-01-02-15_04_05" with or without "_UTC". It ignores all other
// names, such as a manual snapshot's. A name proves neither who took a snapshot
// nor what it holds, so verify the contents separately. A snapshot that was
// removed and created again under the same name, and a schedule replaced
// within the second of its creation, cannot be detected.
type SnapshotRetention struct {
	Count   int
	History []snapschedule.Status
}

// SnapshotRetentionMismatchReason names why a listing does not satisfy a
// SnapshotRetention expectation.
type SnapshotRetentionMismatchReason string

// The reasons a SnapshotRetentionEvaluation reports. After
// SnapshotRetentionMismatchRule, SnapshotRetentionMismatchHistory or
// SnapshotRetentionMismatchMoving, the other names are not compared.
const (
	// SnapshotRetentionMismatchInactive: the module deactivated the schedule.
	SnapshotRetentionMismatchInactive SnapshotRetentionMismatchReason = "inactive"
	// SnapshotRetentionMismatchRule: the directory's retention is not n=Count
	// alone. Other rules keep snapshots by time, which Count cannot state.
	SnapshotRetentionMismatchRule SnapshotRetentionMismatchReason = "rule"
	// SnapshotRetentionMismatchHistory: the time of one of the newest Count
	// snapshots was never observed, or fewer were taken. The listing is
	// undecided, not wrong: evaluate again after more snapshots.
	SnapshotRetentionMismatchHistory SnapshotRetentionMismatchReason = "insufficient-history"
	// SnapshotRetentionMismatchMoving: the listing holds a name newer than the
	// schedule's last snapshot, because the module was taking one or because
	// something else created that name. List again.
	SnapshotRetentionMismatchMoving SnapshotRetentionMismatchReason = "moving"
	// SnapshotRetentionMismatchMissing: a snapshot that must be kept is not
	// listed.
	SnapshotRetentionMismatchMissing SnapshotRetentionMismatchReason = "missing"
	// SnapshotRetentionMismatchStale: an older snapshot of the schedule is
	// still listed. Right after a new snapshot, its pruning may be pending.
	SnapshotRetentionMismatchStale SnapshotRetentionMismatchReason = "stale"
	// SnapshotRetentionMismatchExtra: a listed name has the time of no observed
	// snapshot, or repeats one in the other spelling. It can belong to a
	// snapshot that the history skipped or to something else.
	SnapshotRetentionMismatchExtra SnapshotRetentionMismatchReason = "extra"
)

// SnapshotRetentionMismatch is one difference. Name is the snapshot, in the
// listed spelling or, for a missing one, with "_UTC", and empty for a
// mismatch of the schedule. Want and Observed are the compared values as text,
// empty when Name and Reason say it all.
type SnapshotRetentionMismatch struct {
	Reason               SnapshotRetentionMismatchReason
	Name, Want, Observed string
}

// String names the snapshot, the reason and the compared values.
func (m SnapshotRetentionMismatch) String() string {
	text := strings.TrimSpace(m.Name + " " + string(m.Reason))
	if m.Want == "" && m.Observed == "" {
		return text
	}
	return fmt.Sprintf("%s: want %s, observed %s", text, m.Want, m.Observed)
}

// SnapshotRetentionEvaluation is the result of evaluating one listing.
// Expectation and Observed are copies of what was evaluated. Creations are the
// observed snapshot times by the schedule's Created count. Mismatches are
// ordered inactive, rule, insufficient history, moving, missing and then stale
// and extra names as listed. Matched means there are none.
type SnapshotRetentionEvaluation struct {
	Expectation SnapshotRetention
	Observed    snapschedule.SnapshotListing
	Creations   map[int]time.Time
	Mismatches  []SnapshotRetentionMismatch
	Matched     bool
}

// String summarizes the expectation, the listing and at most eight mismatches.
func (e SnapshotRetentionEvaluation) String() string {
	var b strings.Builder
	s := e.Observed.Status
	fmt.Fprintf(&b, "snapshot retention of %s every %s want newest %d with created=%d pruned=%d in %d names: ",
		s.Path, s.Schedule, e.Expectation.Count, s.Created, s.Pruned, len(e.Observed.Names))
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one listing against the expectation. It reads only its
// arguments and performs no query, wait or retry. A mismatch is a result. An
// error means that there is no verdict.
//
// A Count below 1 is ceph.ErrInvalidRequest, and so is a History with a state
// of another schedule than the listing's. A listing without its identities or
// with a repeated or empty name, a state with negative counters or without the
// time of its last snapshot, counters that go back from one state to the next
// or to the listing's, and times that do not increase with the snapshots are
// malformed observations, never a mismatch.
//
//purpose:observation
func (e SnapshotRetention) Evaluate(observed snapschedule.SnapshotListing) (SnapshotRetentionEvaluation, error) {
	if e.Count < 1 {
		return SnapshotRetentionEvaluation{}, fmt.Errorf("%w: CephFS snapshot retention expectation keeps %d snapshots", ceph.ErrInvalidRequest, e.Count)
	}
	if err := validateSnapshotListing(observed); err != nil {
		return SnapshotRetentionEvaluation{}, fmt.Errorf("malformed CephFS snapshot listing: %w", err)
	}
	for i, state := range e.History {
		if !sameSchedule(state, observed.Status) {
			return SnapshotRetentionEvaluation{}, fmt.Errorf("%w: CephFS snapshot retention history entry %d is of another schedule: %s, listed %s", ceph.ErrInvalidRequest, i, scheduleText(state), scheduleText(observed.Status))
		}
	}
	creations, err := snapshotCreations(append(slices.Clone(e.History), observed.Status))
	if err != nil {
		return SnapshotRetentionEvaluation{}, fmt.Errorf("malformed CephFS snapshot schedule history: %w", err)
	}
	result := SnapshotRetentionEvaluation{Expectation: e.clone(), Observed: cloneSnapshotListing(observed), Creations: creations}
	result.Mismatches = e.mismatches(observed, creations)
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func (e SnapshotRetention) mismatches(observed snapschedule.SnapshotListing, creations map[int]time.Time) []SnapshotRetentionMismatch {
	var out []SnapshotRetentionMismatch
	status := observed.Status
	if !status.Active {
		out = append(out, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchInactive})
	}
	if want := map[string]int{"n": e.Count}; !maps.Equal(status.Retention, want) {
		return append(out, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchRule, Want: fmt.Sprint(want), Observed: fmt.Sprint(status.Retention)})
	}
	kept := map[time.Time]bool{} // whether a listed name was found for it
	for ordinal := status.Created - e.Count + 1; ordinal <= status.Created; ordinal++ {
		at, known := creations[ordinal]
		if !known {
			return append(out, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchHistory,
				Want: fmt.Sprintf("the times of the newest %d snapshots", e.Count), Observed: fmt.Sprintf("created %d with known times of %v", status.Created, slices.Sorted(maps.Keys(creations)))})
		}
		kept[at] = false
	}
	known := map[time.Time]bool{}
	for _, at := range creations {
		known[at] = true
	}
	var moving, unexpected []SnapshotRetentionMismatch
	for _, name := range observed.Names {
		at, ok := scheduledSnapshotTime(name)
		if !ok {
			continue
		}
		found, wanted := kept[at]
		switch {
		case at.After(status.Last):
			moving = append(moving, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchMoving, Name: name,
				Want: "none after " + status.Last.UTC().Format(time.RFC3339), Observed: at.Format(time.RFC3339)})
		case wanted && !found:
			kept[at] = true
		case !wanted && known[at]:
			unexpected = append(unexpected, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchStale, Name: name})
		default:
			unexpected = append(unexpected, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchExtra, Name: name})
		}
	}
	if len(moving) > 0 {
		return append(out, moving...)
	}
	for _, at := range slices.SortedFunc(maps.Keys(kept), time.Time.Compare) {
		if !kept[at] {
			out = append(out, SnapshotRetentionMismatch{Reason: SnapshotRetentionMismatchMissing, Name: scheduledPrefix + at.Format(scheduledTime) + "_UTC"})
		}
	}
	return append(out, unexpected...)
}

const (
	scheduledPrefix = "scheduled-"
	scheduledTime   = "2006-01-02-15_04_05"
)

// scheduledSnapshotTime reads the time that name spells as the module does.
func scheduledSnapshotTime(name string) (time.Time, bool) {
	text, ok := strings.CutPrefix(name, scheduledPrefix)
	if !ok {
		return time.Time{}, false
	}
	text = strings.TrimSuffix(text, "_UTC")
	at, err := time.Parse(scheduledTime, text)
	// Parse accepts more than Format writes, such as a fraction.
	return at, err == nil && at.Format(scheduledTime) == text
}

// snapshotCreations returns the time of each snapshot that was the last one in
// one of states, which are oldest first, by its Created count.
func snapshotCreations(states []snapschedule.Status) (map[int]time.Time, error) {
	creations := map[int]time.Time{}
	var previous snapschedule.Status
	for i, state := range states {
		switch {
		case state.Created < 0 || state.Pruned < 0 || (state.Created == 0) != state.Last.IsZero():
			return nil, fmt.Errorf("state %d has created=%d pruned=%d last=%s", i, state.Created, state.Pruned, state.Last)
		case state.Created < previous.Created || state.Pruned < previous.Pruned:
			return nil, fmt.Errorf("the counters went back from created=%d pruned=%d to created=%d pruned=%d", previous.Created, previous.Pruned, state.Created, state.Pruned)
		case state.Created == previous.Created && !state.Last.Equal(previous.Last):
			return nil, fmt.Errorf("snapshot %d has the times %s and %s", state.Created, previous.Last, state.Last)
		case state.Created > previous.Created && !state.Last.After(previous.Last):
			return nil, fmt.Errorf("snapshot %d at %s is not newer than snapshot %d at %s", state.Created, state.Last, previous.Created, previous.Last)
		}
		if state.Created > 0 {
			creations[state.Created] = state.Last.UTC()
		}
		previous = state
	}
	return creations, nil
}

func validateSnapshotListing(o snapschedule.SnapshotListing) error {
	s := o.Status
	if o.FilesystemID < 1 || o.Inode == 0 || s.Path == "" || s.Schedule == "" || s.Start.IsZero() || s.Added.IsZero() {
		return fmt.Errorf("it lacks an identity: filesystem ID %d, inode %d, %s", o.FilesystemID, o.Inode, scheduleText(s))
	}
	seen := map[string]bool{}
	for _, name := range o.Names {
		if name == "" {
			return errors.New("it has an empty name")
		}
		if seen[name] {
			return fmt.Errorf("it repeats %q", name)
		}
		seen[name] = true
	}
	return nil
}

func sameSchedule(a, b snapschedule.Status) bool {
	return a.Path == b.Path && a.Schedule == b.Schedule && a.Start.Equal(b.Start) && a.Added.Equal(b.Added)
}

func scheduleText(s snapschedule.Status) string {
	return fmt.Sprintf("%s of %s starting %s, added %s", s.Schedule, s.Path, s.Start.Format(time.RFC3339), s.Added.Format(time.RFC3339))
}

func (e SnapshotRetention) clone() SnapshotRetention {
	e.History = slices.Clone(e.History)
	for i := range e.History {
		e.History[i] = cloneScheduleStatus(e.History[i])
	}
	return e
}

func cloneSnapshotListing(o snapschedule.SnapshotListing) snapschedule.SnapshotListing {
	o.Status, o.Names = cloneScheduleStatus(o.Status), slices.Clone(o.Names)
	return o
}

func cloneScheduleStatus(s snapschedule.Status) snapschedule.Status {
	s.Retention, s.Raw = maps.Clone(s.Retention), slices.Clone(s.Raw)
	return s
}
