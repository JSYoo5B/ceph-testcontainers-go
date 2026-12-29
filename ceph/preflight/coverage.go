package preflight

import "slices"

// Operation selects the prerequisites to look for in a saved Report.
// Supply RBD only for CapabilityKernelRBD, even for a raw mapping.
type Operation struct {
	Capability Capability
	RBD        RBDProbe
}

// Coverage describes the evidence for one operation. Requested means the
// report lists the capability. Complete means all required checks apply
// and have recognized states, including unknown and not-run. Verdict is
// the recorded verdict only for complete coverage, StateNotRun for an
// unrequested capability and StateUnknown for gaps.
//
// CollectionFailures lists failed observations and CleanupFailures names
// helpers whose removal was unconfirmed across the whole snapshot. Neither
// changes an independent verdict. Keep the original Observe error too.
type Coverage struct {
	Capability         Capability
	Requested          bool
	Complete           bool
	Verdict            State
	Gaps               []CoverageGap
	CollectionFailures []CheckKey
	CleanupFailures    []string
}

// CoverageGap names a missing or inapplicable check. Key is empty for
// problems with the report or operation as a whole. Reason describes
// the problem independently of the recorded check's State.
type CoverageGap struct {
	Key    CheckKey
	Reason string
}

// Coverage compares the recorded evidence with the checks Observe would
// plan for op. It needs no engine, images or host address. Inspection
// alone cannot cover helper checks. An older report without the exact
// RBD probe identity cannot establish coverage for a kernel RBD operation.
// A gap proves no prerequisite missing. The caller decides whether the
// snapshot applies to the current environment and what to do next.
//
//purpose:observation,evidence
func (r *Report) Coverage(op Operation) Coverage {
	c := Coverage{Capability: op.Capability, Verdict: StateUnknown}
	if r == nil {
		c.gap("", "missing-report")
		return c
	}
	if r.SchemaVersion != SchemaVersion {
		c.gap("", "unsupported-schema")
		return c
	}
	c.Requested = slices.Contains(r.Capabilities, op.Capability)
	if r.Level != LevelHelper && r.Level != LevelInspect {
		c.gap("", "invalid-level")
		return c
	}
	rows := c.index(r)
	required := op.checks()
	if required == nil {
		c.gap("", "invalid-operation")
		return c
	}
	if !c.Requested {
		c.Verdict = StateNotRun
		return c
	}
	if op.Capability == CapabilityKernelRBD {
		c.compareRBD(r.RBD, op.RBD)
	}
	c.compareChecks(r, rows, required)
	c.Complete = len(c.Gaps) == 0
	if c.Complete {
		c.Verdict = r.Verdict(op.Capability)
	}
	return c
}

func (c *Coverage) index(r *Report) map[CheckKey][]Check {
	// Keep multiplicity. Lookup alone would hide contradictory rows.
	rows := make(map[CheckKey][]Check)
	for _, row := range r.Checks {
		rows[row.Key] = append(rows[row.Key], row)
		if row.State == StateUnknown && !(r.Level == LevelInspect && row.Key == CheckKeyHostNetworkReach) {
			c.CollectionFailures = append(c.CollectionFailures, row.Key)
		}
	}
	for _, h := range r.Helpers {
		if !h.Released || h.Cleanup != "" {
			c.CleanupFailures = append(c.CleanupFailures, h.Name)
		}
	}
	return rows
}

func (c *Coverage) compareRBD(recorded, want RBDProbe) {
	if recorded == want {
		return
	}
	reason := "different-rbd-probe"
	if recorded.Mode == "" || (recorded.Mode != "raw" && recorded.Filesystem == "") {
		reason = "missing-rbd-probe"
	}
	c.gap(CheckKeyKernelRBDFilesystem, reason)
	if want.Mode == "fresh" && recorded.Mode == "fresh" {
		c.gap(CheckKeyKernelRBDFormatter, reason)
	}
}

func (c *Coverage) compareChecks(r *Report, rows map[CheckKey][]Check, required []Check) {
	expected := make(map[CheckKey]bool)
	for _, check := range required {
		key := check.Key
		expected[key] = true
		if reason := checkGap(rows[key], c.Capability); reason != "" {
			c.gap(key, reason)
		} else if r.Level == LevelInspect && (!slices.Contains(inspectKeys, key) || key == CheckKeyHostNetworkReach) {
			c.gap(key, "inspect-only")
		}
	}
	// An extra association would also change the recorded verdict.
	for _, row := range r.Checks {
		if !expected[row.Key] && slices.Contains(row.Capabilities, c.Capability) {
			c.gap(row.Key, "unexpected-association")
		}
	}
}

func (c *Coverage) gap(key CheckKey, reason string) {
	c.Gaps = append(c.Gaps, CoverageGap{Key: key, Reason: reason})
}

func checkGap(rows []Check, capability Capability) string {
	if len(rows) == 0 {
		return "missing"
	}
	if len(rows) != 1 {
		return "duplicate"
	}
	if !slices.Contains(rows[0].Capabilities, capability) {
		return "missing-association"
	}
	switch rows[0].State {
	case StateObserved, StateUnavailable, StateNotRun, StateUnknown:
		return ""
	default:
		return "invalid-state"
	}
}

func (op Operation) checks() []Check {
	if op.Capability != CapabilityKernelRBD && op.RBD != (RBDProbe{}) {
		return nil
	}
	if op.Capability == CapabilityEngine {
		return plan(nil)
	}
	if !slices.Contains(capabilities, op.Capability) {
		return nil
	}
	checks := plan([]Capability{op.Capability})
	if op.Capability != CapabilityKernelRBD {
		return checks
	}
	switch op.RBD.Mode {
	case "raw":
		if op.RBD.Filesystem != "" {
			return nil
		}
	case "clone", "fresh":
		switch op.RBD.Filesystem {
		case "ext4", "xfs", "btrfs":
		default:
			return nil
		}
	default:
		return nil
	}
	r := Report{Checks: checks}
	op.RBD.plan(&r)
	return r.Checks
}
