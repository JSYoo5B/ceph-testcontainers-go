package expect

import (
	"fmt"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// ManagerPromotion selects one baseline standby by both name and GID.
// It must become the available active MGR in a later map. RequireReturn
// additionally requires a standby with the baseline active name and a GID
// absent from the whole baseline. Leave it false to check promotion alone.
type ManagerPromotion struct {
	Standby       string
	StandbyGID    uint64
	RequireReturn bool
}

// ManagerPromotionReason identifies a failed condition in a pair of MGRMaps.
type ManagerPromotionReason string

const (
	// PromotionEpochUnchanged means the two maps have the same epoch.
	PromotionEpochUnchanged ManagerPromotionReason = "epoch-unchanged"
	// PromotionEpochRegressed means the second map predates the baseline.
	PromotionEpochRegressed ManagerPromotionReason = "epoch-regressed"
	// PromotionAbsent means a required manager is missing.
	PromotionAbsent ManagerPromotionReason = "absent"
	// PromotionRole means the registration is in the other role.
	PromotionRole ManagerPromotionReason = "role"
	// PromotionGID means the name is present without the required GID.
	PromotionGID ManagerPromotionReason = "gid"
	// PromotionUnavailable means the current map reports no available manager.
	PromotionUnavailable ManagerPromotionReason = "unavailable"
)

// ManagerPromotionMismatch describes one failed condition. Name is empty
// for a map-wide condition. Want identifies the checkpoint and requirement.
type ManagerPromotionMismatch struct {
	Reason         ManagerPromotionReason
	Name           string
	Want, Observed string
}

// String reports the target, required condition and observed value.
func (m ManagerPromotionMismatch) String() string {
	target := "MGRMap"
	if m.Name != "" {
		target = managerName(m.Name)
	}
	return fmt.Sprintf("%s %s: want %s, observed %s", target, m.Reason, m.Want, m.Observed)
}

// ManagerPromotionEvaluation retains independent copies of both maps.
// Mismatches cover epoch, baseline roles, promotion, availability and
// optional return in that order. Matched means there are no mismatches.
type ManagerPromotionEvaluation struct {
	Expectation        ManagerPromotion
	Baseline, Observed ceph.ManagerStatus
	Mismatches         []ManagerPromotionMismatch
	Matched            bool
}

// String summarizes the checkpoints and at most eight mismatches.
func (r ManagerPromotionEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "MGRMap %d -> %d promote mgr.%s gid %d", r.Baseline.Epoch, r.Observed.Epoch, r.Expectation.Standby, r.Expectation.StandbyGID)
	if r.Expectation.RequireReturn {
		fmt.Fprintf(&b, " and re-register %s", managerName(r.Baseline.ActiveName))
	}
	b.WriteString(": ")
	expectfmt.WriteMismatches(&b, r.Matched, r.Mismatches)
	return b.String()
}

// Evaluate compares two successful observations from the same cluster.
// ManagerStatus has no FSID, so the caller must ensure provenance. Skip
// watch gaps and keep the original baseline for both checkpoints. Epochs
// need not be consecutive. Neither continuity nor service reachability
// follows from a match.
//
// An empty standby name or zero GID is ceph.ErrInvalidRequest. A missing
// epoch (zero) or malformed registration in either map gives an error and
// no verdict. A well-formed map without an active MGR is a mismatch.
// Evaluate performs no I/O and retains no caller-owned slices.
//
//purpose:observation
func (e ManagerPromotion) Evaluate(baseline, observed ceph.ManagerStatus) (ManagerPromotionEvaluation, error) {
	if e.Standby == "" || e.StandbyGID == 0 {
		return ManagerPromotionEvaluation{}, fmt.Errorf("%w: promotion requires a standby name and GID", ceph.ErrInvalidRequest)
	}
	r := ManagerPromotionEvaluation{Expectation: e, Baseline: baseline, Observed: observed}
	for i, status := range []*ceph.ManagerStatus{&r.Baseline, &r.Observed} {
		phase := []string{"baseline", "current"}[i]
		if status.Epoch == 0 {
			return ManagerPromotionEvaluation{}, fmt.Errorf("%s MGRMap has no epoch", phase)
		}
		if _, err := managerObservation(*status); err != nil {
			return ManagerPromotionEvaluation{}, fmt.Errorf("%s MGRMap: %w", phase, err)
		}
		status.Standbys = slices.Clone(status.Standbys)
	}
	if observed.Epoch <= baseline.Epoch {
		reason := PromotionEpochUnchanged
		if observed.Epoch < baseline.Epoch {
			reason = PromotionEpochRegressed
		}
		r.add(reason, "", fmt.Sprintf("epoch > %d", baseline.Epoch), fmt.Sprint(observed.Epoch))
	}
	if baseline.ActiveName == "" {
		r.add(PromotionAbsent, "", "baseline active", "none")
	}
	r.checkRole(baseline, false)
	r.checkRole(observed, true)
	if !observed.Available {
		r.add(PromotionUnavailable, "", "available", "unavailable")
	}
	if e.RequireReturn && baseline.ActiveName != "" {
		r.checkReturn()
	}
	r.Matched = len(r.Mismatches) == 0
	return r, nil
}

func (r *ManagerPromotionEvaluation) add(reason ManagerPromotionReason, name, want, observed string) {
	r.Mismatches = append(r.Mismatches, ManagerPromotionMismatch{Reason: reason, Name: name, Want: want, Observed: observed})
}

// A repeated name can occur in either role. Locate the exact registration
// before reporting other GIDs, regardless of standby order.
func (r *ManagerPromotionEvaluation) checkRole(status ceph.ManagerStatus, active bool) {
	name, gid := r.Expectation.Standby, r.Expectation.StandbyGID
	role := "baseline standby"
	if active {
		role = "current active"
	}
	want := fmt.Sprintf("%s gid %d", role, gid)
	standbys := standbyGIDs(status, name)
	isActive := status.ActiveName == name && status.ActiveGID == gid
	isStandby := slices.Contains(standbys, gid)
	switch {
	case active && isActive, !active && isStandby:
		return
	case isActive:
		r.add(PromotionRole, name, want, "active")
	case isStandby:
		r.add(PromotionRole, name, want, "standby")
	case status.ActiveName == name:
		r.add(PromotionGID, name, want, fmt.Sprintf("active gid %d, standby gids %v", status.ActiveGID, standbys))
	case len(standbys) > 0:
		r.add(PromotionGID, name, want, fmt.Sprintf("standby gids %v", standbys))
	default:
		r.add(PromotionAbsent, name, want, fmt.Sprintf("absent, active %s gid %d", managerName(status.ActiveName), status.ActiveGID))
	}
}

func standbyGIDs(status ceph.ManagerStatus, name string) []uint64 {
	var gids []uint64
	for _, standby := range status.Standbys {
		if standby.Name == name {
			gids = append(gids, standby.GID)
		}
	}
	slices.Sort(gids)
	return gids
}

func (r *ManagerPromotionEvaluation) checkReturn() {
	name := r.Baseline.ActiveName
	want := fmt.Sprintf("returned standby with a new gid (former active gid %d)", r.Baseline.ActiveGID)
	gids := standbyGIDs(r.Observed, name)
	if len(gids) == 0 {
		if r.Observed.ActiveName == name {
			r.add(PromotionRole, name, want, "active")
		} else {
			r.add(PromotionAbsent, name, want, "absent")
		}
		return
	}
	registered := map[uint64]bool{r.Baseline.ActiveGID: true}
	for _, standby := range r.Baseline.Standbys {
		registered[standby.GID] = true
	}
	for _, gid := range gids {
		if !registered[gid] {
			return
		}
	}
	r.add(PromotionGID, name, want, fmt.Sprintf("standby gids %v", gids))
}
