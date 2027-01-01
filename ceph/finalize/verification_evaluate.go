package finalize

import (
	"fmt"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

func (r *verificationRule) matches(e verificationEvent) bool {
	if r.daemon != "" && r.daemon != e.source {
		return false
	}
	if r.event != "" && string(r.event) != e.event {
		return false
	}
	if r.process != "" && r.process != e.process {
		return false
	}
	if r.pattern == nil {
		return true
	}
	if e.event != "crash" {
		return r.pattern.MatchString(e.match)
	}
	return slices.ContainsFunc(e.signature, r.pattern.MatchString)
}

// evaluateVerificationCheck matches each event, in order, with the first
// expectation that matches it and still permits one more.
func evaluateVerificationCheck(events []verificationEvent, rules []*verificationRule, gaps []VerificationGap, maxFindings int) VerificationCheck {
	check := VerificationCheck{Findings: []VerificationFinding{}, Expectations: []ExpectationResult{}, Gaps: append([]VerificationGap{}, gaps...)}
	for _, r := range rules {
		r.matched = 0
	}
	var unexpected, permitted []VerificationFinding
	for _, e := range events {
		finding := VerificationFinding{Source: e.source, ContainerID: e.containerID, Event: e.event, Time: e.time, Text: e.text, Truncated: e.truncated, CrashID: e.crashID}
		for _, r := range rules {
			if (r.max == 0 || r.matched < r.max) && r.matches(e) {
				r.matched++
				finding.Expectation = r.name
				break
			}
		}
		if finding.Expectation == "" {
			unexpected = append(unexpected, finding)
		} else {
			permitted = append(permitted, finding)
		}
	}
	check.Unexpected, check.Permitted = len(unexpected), len(permitted)
	unsatisfied := false
	for _, r := range rules {
		result := ExpectationResult{Name: r.name, Required: r.required, MinCount: r.minCount, MaxCount: r.max, Matched: r.matched, Satisfied: !r.required || r.matched >= r.minCount}
		unsatisfied = unsatisfied || !result.Satisfied
		check.Expectations = append(check.Expectations, result)
	}
	retained := append(unexpected, permitted...)
	if len(retained) > maxFindings {
		check.OmittedFindings = len(retained) - maxFindings
		retained = retained[:maxFindings]
	}
	check.Findings = append(check.Findings, retained...)
	switch {
	case check.Unexpected > 0 || unsatisfied:
		check.Outcome = VerificationUnexpected
	case len(check.Gaps) > 0:
		check.Outcome = VerificationIncomplete
	default:
		check.Outcome = VerificationClean
	}
	return check
}

var verificationNotes = []string{
	"The log window uses Docker engine timestamps: its start is sampled after the activation crash-directory reads, and its end before evaluation evidence reads. Finalization cleanups and termination follow evaluation.",
	"Log coverage is the Docker log stream of each container generation selected at activation, read only with the json-file driver without rotation and with blocking delivery (mode=non-blocking can drop lines); lines that a daemon did not write to its output, such as those below its log level, are not covered. A cluster log entry is an event by the severity of its log envelope, and only daemon and MON cluster log envelopes are recognized, including numeric MON priorities, with a MON's cluster log entries restored when its daemon lines split their header; a line with a severity marker in another form is a gap.",
	"Crash selection compares identities visible in the activation and evaluation directory reads, not metadata timestamps. Records becoming visible between the baseline reads and the start sample, or after the end sample but before evaluation reads, can count. A required crash proves new observed metadata, not occurrence during the log interval. Delayed visibility and removed or added containers can leave gaps.",
	"Sources identify the activation generations. Evidence reads are bracketed by generation checks; a change leaves a coverage gap. Positive observations are retained with that gap and are not proof that each event belongs to the activation generation.",
	"Clean is evidence for these sources and this window, not proof that no daemon failed. Scrub results and recovery waits are not verified.",
	"The bug compatibility selection is a build property that the library does not see.",
}

const archivedLogsNote = "With ArchiveLogs, the failure archive keeps every line of the window that the log check read, events or not, in verification-<n>-<name>-logs.jsonl, in the order received, with split cluster log entries restored; the log check retains any lines it read before a gap. Consult the report's coverage and gaps to distinguish an empty read from a skipped source."

func (v *Verification) evaluate(o *verificationObservation) *VerificationReport {
	b := v.baseline
	report := &VerificationReport{SchemaVersion: 1, Name: v.name, Cluster: v.cluster, Images: v.images,
		Window:          VerificationWindow{Phase: "test", StartedAt: b.start, EndedAt: o.end, EvaluatedAt: v.now()},
		Sources:         o.sources,
		LogExpectations: slices.Clone(v.config.Logs), CrashExpectations: slices.Clone(v.config.Crashes), Notes: slices.Clone(verificationNotes),
		logLines: o.lines, archiveLogs: v.config.ArchiveLogs}
	if v.config.ArchiveLogs {
		report.Notes = append(report.Notes, archivedLogsNote)
	}
	if report.Sources == nil {
		report.Sources = []VerificationSource{}
	}
	if report.LogExpectations == nil {
		report.LogExpectations = []LogExpectation{}
	}
	if report.CrashExpectations == nil {
		report.CrashExpectations = []CrashExpectation{}
	}
	logGaps := slices.Concat(b.logGaps, o.gaps, o.logGaps)
	crashGaps := slices.Concat(b.crashGaps, o.gaps, o.crashGap)
	report.Logs = evaluateVerificationCheck(o.logs, v.logs, logGaps, v.config.MaxFindings)
	report.Crashes = evaluateVerificationCheck(o.crashes, v.crashes, crashGaps, v.config.MaxFindings)
	switch {
	case report.Logs.Outcome == VerificationUnexpected || report.Crashes.Outcome == VerificationUnexpected:
		report.Outcome = VerificationUnexpected
	case report.Logs.Outcome == VerificationIncomplete || report.Crashes.Outcome == VerificationIncomplete:
		report.Outcome = VerificationIncomplete
	default:
		report.Outcome = VerificationClean
	}
	return report
}

// summary is one bounded line about the report.
func (r *VerificationReport) summary() string {
	parts := []string{string(r.Outcome)}
	for _, check := range []struct {
		name  string
		check VerificationCheck
	}{{"logs", r.Logs}, {"crashes", r.Crashes}} {
		part := fmt.Sprintf("%s %s (%d unexpected, %d permitted, %d gaps", check.name, check.check.Outcome, check.check.Unexpected, check.check.Permitted, len(check.check.Gaps))
		var unsatisfied []string
		for _, result := range check.check.Expectations {
			if !result.Satisfied {
				unsatisfied = append(unsatisfied, fmt.Sprintf("%s matched %d of %d", result.Name, result.Matched, result.MinCount))
			}
		}
		if len(unsatisfied) > 0 {
			part += "; required but missing: " + strings.Join(unsatisfied, ", ")
		}
		if check.check.Unexpected > 0 {
			first := check.check.Findings[0]
			part += fmt.Sprintf("; first unexpected: %s %s %q", first.Source, first.Event, first.Text)
		}
		if len(check.check.Gaps) > 0 {
			first := check.check.Gaps[0]
			part += fmt.Sprintf("; first gap: %s %s", first.Source, first.Reason)
		}
		parts = append(parts, part+")")
	}
	text, _ := evidence.BoundText(strings.Join(parts, "; "), 4096)
	return text
}
