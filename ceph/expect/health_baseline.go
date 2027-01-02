package expect

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/healthexpiry"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// HealthBaseline requires a later health observation of the same cluster to
// report the same checks and stored mutes as Snapshot, an observation that
// ceph.Observer.HealthDetails returned earlier.
//
// It compares the fields that ceph.Observer.WatchHealth compares: the
// overall status, the set of check codes, each check's severity, signed
// summary count (zero included) and muted flag, and each stored mute's
// count, sticky flag and reported expiry. Checks and mutes are compared
// separately, so a mute that outlives its check stays visible. Their order,
// and every summary and detail message, is ignored. Expiry is compared as
// reported, never with a clock.
//
// Unlike Health, which states selected conditions and skips a zero count,
// every difference from the baseline is a mismatch. The caller decides which
// are acceptable. Equal endpoints prove neither that the service recovered
// nor that no fault occurred between them.
type HealthBaseline struct {
	Snapshot ceph.HealthSnapshot
}

// HealthDifferenceReason names how a health observation differs from its
// baseline.
type HealthDifferenceReason string

// The reasons a HealthBaselineEvaluation reports.
const (
	// HealthDifferenceFSID means that the observation belongs to another
	// cluster. Nothing else is compared.
	HealthDifferenceFSID HealthDifferenceReason = "fsid"
	// HealthDifferenceStatus means that the overall status differs.
	HealthDifferenceStatus HealthDifferenceReason = "status"
	// HealthDifferenceCheckAdded means that a check is reported that the
	// baseline lacks.
	HealthDifferenceCheckAdded HealthDifferenceReason = "check-added"
	// HealthDifferenceCheckRemoved means that a check of the baseline is no
	// longer reported.
	HealthDifferenceCheckRemoved HealthDifferenceReason = "check-removed"
	// HealthDifferenceSeverity means that a check reports another severity.
	HealthDifferenceSeverity HealthDifferenceReason = "severity"
	// HealthDifferenceCount means that a check reports another summary count.
	HealthDifferenceCount HealthDifferenceReason = "count"
	// HealthDifferenceMuted means that a check reports another muted flag.
	HealthDifferenceMuted HealthDifferenceReason = "muted"
	// HealthDifferenceMuteAdded means that a mute is stored that the baseline
	// lacks.
	HealthDifferenceMuteAdded HealthDifferenceReason = "mute-added"
	// HealthDifferenceMuteRemoved means that a stored mute of the baseline is
	// gone.
	HealthDifferenceMuteRemoved HealthDifferenceReason = "mute-removed"
	// HealthDifferenceMuteCount means that a stored mute records another
	// count.
	HealthDifferenceMuteCount HealthDifferenceReason = "mute-count"
	// HealthDifferenceMuteSticky means that a stored mute reports another
	// sticky flag.
	HealthDifferenceMuteSticky HealthDifferenceReason = "mute-sticky"
	// HealthDifferenceMuteExpiry means that a stored mute reports another
	// expiry.
	HealthDifferenceMuteExpiry HealthDifferenceReason = "mute-expiry"
)

// HealthDifference is one field that differs from the baseline. Code is the
// check or mute code, empty for HealthDifferenceFSID and
// HealthDifferenceStatus. Want is the baseline value and Observed the later
// one, "absent" on the side that lacks the check or mute.
type HealthDifference struct {
	Reason         HealthDifferenceReason
	Code           string
	Want, Observed string
}

// String names the code, the reason and both values.
func (d HealthDifference) String() string {
	target := string(d.Reason)
	if d.Code != "" {
		target = d.Code + " " + target
	}
	return fmt.Sprintf("%s: want %s, observed %s", target, d.Want, d.Observed)
}

// HealthBaselineEvaluation is the result of comparing one health observation
// with a baseline. Expectation and Observed are deep copies of what was
// compared. Mismatches list the FSID or status first, then the codes in
// ascending order, each code's check before its mute and its reasons in the
// order of the reason constants. Matched means there are none.
type HealthBaselineEvaluation struct {
	Expectation HealthBaseline
	Observed    ceph.HealthSnapshot
	Mismatches  []HealthDifference
	Matched     bool
}

// String summarizes both observations and at most eight differences. It
// contains no summary or detail message.
func (e HealthBaselineEvaluation) String() string {
	var b strings.Builder
	base := e.Expectation.Snapshot
	fmt.Fprintf(&b, "health want baseline %s with %d checks, %d mutes in %s with %d checks, %d mutes: ",
		base.Status, len(base.Checks), len(base.Mutes), e.Observed.Status, len(e.Observed.Checks), len(e.Observed.Mutes))
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate compares one successful ceph.Observer.HealthDetails observation
// with the baseline. It reads only its arguments: no query, wait or retry. A
// difference is a result; an error means no verdict. A baseline without a
// valid FSID, with an invalid status, severity or mute expiry, an empty code
// or a repeated mute, whose muted flags disagree with its stored mutes or
// whose status is not that of its worst unmuted check is
// ceph.ErrInvalidRequest. The same defect in the observation is a malformed
// observation. The result shares no slice or map
// with its arguments.
//
//purpose:observation
func (e HealthBaseline) Evaluate(observed ceph.HealthSnapshot) (HealthBaselineEvaluation, error) {
	base := e.Snapshot
	if _, ok := nativeUUID(base.FSID); !ok {
		return HealthBaselineEvaluation{}, fmt.Errorf("%w: health baseline has no valid FSID", ceph.ErrInvalidRequest)
	}
	baseMutes, _, err := healthObservation(base, base.FSID)
	if err == nil {
		err = consistentHealth(base, baseMutes)
	}
	if err != nil {
		return HealthBaselineEvaluation{}, fmt.Errorf("%w: health baseline: %w", ceph.ErrInvalidRequest, err)
	}
	mutes, otherCluster, err := healthObservation(observed, base.FSID)
	if err == nil {
		err = consistentHealth(observed, mutes)
	}
	if err != nil {
		return HealthBaselineEvaluation{}, err
	}

	result := HealthBaselineEvaluation{Expectation: HealthBaseline{Snapshot: cloneHealth(base)}, Observed: cloneHealth(observed)}
	differ := func(reason HealthDifferenceReason, code, want, got string) {
		if want != got {
			result.Mismatches = append(result.Mismatches, HealthDifference{Reason: reason, Code: code, Want: want, Observed: got})
		}
	}
	if otherCluster {
		differ(HealthDifferenceFSID, "", base.FSID, observed.FSID)
		return result, nil
	}
	differ(HealthDifferenceStatus, "", base.Status, observed.Status)
	const absent = "absent"
	for _, code := range healthCodeUnion(base.Checks, observed.Checks, baseMutes, mutes) {
		before, had := base.Checks[code]
		after, has := observed.Checks[code]
		switch {
		case had && has:
			differ(HealthDifferenceSeverity, code, before.Severity, after.Severity)
			differ(HealthDifferenceCount, code, strconv.FormatInt(before.Count, 10), strconv.FormatInt(after.Count, 10))
			differ(HealthDifferenceMuted, code, healthMuteState(before.Muted), healthMuteState(after.Muted))
		case has:
			differ(HealthDifferenceCheckAdded, code, absent, healthCheckText(after))
		case had:
			differ(HealthDifferenceCheckRemoved, code, healthCheckText(before), absent)
		}
		stored, had := baseMutes[code]
		current, has := mutes[code]
		switch {
		case had && has:
			differ(HealthDifferenceMuteCount, code, strconv.FormatInt(stored.Count, 10), strconv.FormatInt(current.Count, 10))
			differ(HealthDifferenceMuteSticky, code, strconv.FormatBool(stored.Sticky), strconv.FormatBool(current.Sticky))
			if stored.ExpiresAt != current.ExpiresAt {
				differ(HealthDifferenceMuteExpiry, code, healthExpiryText(stored), healthExpiryText(current))
			}
		case has:
			differ(HealthDifferenceMuteAdded, code, absent, healthStoredMuteText(current))
		case had:
			differ(HealthDifferenceMuteRemoved, code, healthStoredMuteText(stored), absent)
		}
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

// consistentHealth refuses what ceph.Observer.HealthDetails never returns: an
// expiry that is no native timestamp, a muted flag that disagrees with the
// stored mutes and a status other than that of the worst unmuted check.
func consistentHealth(s ceph.HealthSnapshot, mutes map[string]ceph.HealthMute) error {
	for _, m := range s.Mutes {
		if m.ExpiresAt != "" && !healthexpiry.Valid(m.ExpiresAt) {
			return fmt.Errorf("malformed health observation: mute %s has an invalid expiry", m.Code)
		}
	}
	worst := 0
	for code, check := range s.Checks {
		if _, stored := mutes[code]; stored != check.Muted {
			return fmt.Errorf("malformed health observation: the muted flag of check %s disagrees with the stored mutes", code)
		}
		if rank, _ := healthRank(check.Severity); !check.Muted {
			worst = max(worst, rank)
		}
	}
	if status, _ := healthRank(s.Status); status != worst {
		return fmt.Errorf("malformed health observation: status %s is not that of the worst unmuted check", s.Status)
	}
	return nil
}

// healthCodeUnion returns every check and mute code once, in ascending order.
func healthCodeUnion(before, after map[string]ceph.HealthCheck, stored, current map[string]ceph.HealthMute) []string {
	var codes []string
	for _, checks := range []map[string]ceph.HealthCheck{before, after} {
		for code := range checks {
			codes = append(codes, code)
		}
	}
	for _, mutes := range []map[string]ceph.HealthMute{stored, current} {
		for code := range mutes {
			codes = append(codes, code)
		}
	}
	slices.Sort(codes)
	return slices.Compact(codes)
}

func healthExpiryText(m ceph.HealthMute) string {
	if m.ExpiresAt == "" {
		return "none"
	}
	return m.ExpiresAt
}

func healthStoredMuteText(m ceph.HealthMute) string {
	return fmt.Sprintf("count=%d sticky=%t expires=%s", m.Count, m.Sticky, healthExpiryText(m))
}
