package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path"
	"slices"
	"sort"
	"strings"
)

// operator is the one mutation type this command enables, as Gremlins names
// it in reports; operatorStatistic is its key in mutator_statistics.
const (
	operator          = "CONDITIONALS_NEGATION"
	operatorStatistic = "conditionals_negation"
)

// Engine statuses of Gremlins v0.7.0.
const (
	statusKilled     = "KILLED"
	statusLived      = "LIVED"
	statusTimedOut   = "TIMED OUT"
	statusNotViable  = "NOT VIABLE"
	statusNotCovered = "NOT COVERED"
	statusSkipped    = "SKIPPED"
	statusRunnable   = "RUNNABLE"
)

// executed are the statuses of a site whose mutant ran.
var executed = []string{statusKilled, statusLived, statusTimedOut, statusNotViable}

// countOrder is the order of statuses in counts and summaries.
var countOrder = []string{statusKilled, statusLived, statusTimedOut, statusNotViable, statusNotCovered, statusSkipped}

// engineReport is the JSON report of Gremlins v0.7.0. Unknown fields are
// refused, so a format change is an incomplete run rather than a silent
// misreading.
type engineReport struct {
	GoModule          string         `json:"go_module"`
	Files             []engineFile   `json:"files"`
	TestEfficacy      *float64       `json:"test_efficacy"`
	MutationsCoverage *float64       `json:"mutations_coverage"`
	MutantsTotal      *int           `json:"mutants_total"`
	MutantsKilled     *int           `json:"mutants_killed"`
	MutantsLived      *int           `json:"mutants_lived"`
	MutantsNotViable  *int           `json:"mutants_not_viable"`
	MutantsNotCovered *int           `json:"mutants_not_covered"`
	ElapsedTime       *float64       `json:"elapsed_time"`
	MutatorStatistics map[string]int `json:"mutator_statistics"`
}

type engineFile struct {
	FileName  string           `json:"file_name"`
	Mutations []engineMutation `json:"mutations"`
}

type engineMutation struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Line   int    `json:"line"`
	Column int    `json:"column"`
}

// Site is one mutation site and the engine's status for it.
type Site struct {
	File         string `json:"file"`
	Line         int    `json:"line"`
	Column       int    `json:"column"`
	Type         string `json:"type"`
	EngineStatus string `json:"engine_status"`
}

func (s Site) key() string { return fmt.Sprintf("%s:%d:%d:%s", s.File, s.Line, s.Column, s.Type) }

// parseReport reads a Gremlins report of a run on target that mutated only
// selected (module-relative paths) and returns its sites in source order. A
// dry run reports candidates; a full run reports results.
func parseReport(data []byte, module, target string, selected []string, dryRun bool) ([]Site, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("the report is empty")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var rep engineReport
	if err := dec.Decode(&rep); err != nil {
		return nil, fmt.Errorf("the report does not parse: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("the report has data after its object")
	}
	if rep.GoModule != module {
		return nil, fmt.Errorf("the report names module %q, want %q", rep.GoModule, module)
	}
	for name, n := range map[string]*int{
		"mutants_total": rep.MutantsTotal, "mutants_killed": rep.MutantsKilled, "mutants_lived": rep.MutantsLived,
		"mutants_not_viable": rep.MutantsNotViable, "mutants_not_covered": rep.MutantsNotCovered,
	} {
		if n == nil {
			return nil, fmt.Errorf("the report has no %s", name)
		}
	}
	allowed := append(slices.Clone(executed), statusNotCovered, statusSkipped)
	if dryRun {
		allowed = []string{statusRunnable, statusNotCovered, statusSkipped}
	}
	var sites []Site
	seen := map[string]bool{}
	count := map[string]int{}
	for _, f := range rep.Files {
		file := path.Join(target, f.FileName)
		if !slices.Contains(selected, file) {
			return nil, fmt.Errorf("the report has sites in %s, which was not selected", file)
		}
		for _, m := range f.Mutations {
			s := Site{File: file, Line: m.Line, Column: m.Column, Type: m.Type, EngineStatus: m.Status}
			switch {
			case m.Type != operator:
				return nil, fmt.Errorf("%s:%d:%d has operator %s, want %s only", file, m.Line, m.Column, m.Type, operator)
			case !slices.Contains(allowed, m.Status):
				return nil, fmt.Errorf("%s:%d:%d has status %q, which this run cannot leave", file, m.Line, m.Column, m.Status)
			case m.Line < 1 || m.Column < 1:
				return nil, fmt.Errorf("%s has a site without a position", file)
			case seen[s.key()]:
				return nil, fmt.Errorf("%s:%d:%d is reported twice", file, m.Line, m.Column)
			}
			seen[s.key()] = true
			count[m.Status]++
			sites = append(sites, s)
		}
	}
	for name, c := range map[string][2]int{
		"mutants_killed":      {*rep.MutantsKilled, count[statusKilled]},
		"mutants_lived":       {*rep.MutantsLived, count[statusLived]},
		"mutants_not_viable":  {*rep.MutantsNotViable, count[statusNotViable]},
		"mutants_not_covered": {*rep.MutantsNotCovered, count[statusNotCovered]},
		"mutants_total":       {*rep.MutantsTotal, count[statusKilled] + count[statusLived] + count[statusNotViable]},
		operatorStatistic:     {rep.MutatorStatistics[operatorStatistic], len(sites)},
	} {
		if c[0] != c[1] {
			return nil, fmt.Errorf("the report counts %s = %d, but its sites give %d", name, c[0], c[1])
		}
	}
	for name, n := range rep.MutatorStatistics {
		if name != operatorStatistic && n != 0 {
			return nil, fmt.Errorf("the report counts %d %s mutants, which were not enabled", n, name)
		}
	}
	sortSites(sites)
	return sites, nil
}

func sortSites(sites []Site) {
	sort.Slice(sites, func(i, j int) bool {
		a, b := sites[i], sites[j]
		if a.File != b.File {
			return a.File < b.File
		}
		if a.Line != b.Line {
			return a.Line < b.Line
		}
		return a.Column < b.Column
	})
}

// compareRuns checks that the full run reports exactly the dry run's sites,
// and that each candidate ended in a status its dry-run status allows.
func compareRuns(candidates, results []Site) error {
	want := map[string]string{}
	for _, s := range candidates {
		want[s.key()] = s.EngineStatus
	}
	for _, s := range results {
		before, ok := want[s.key()]
		if !ok {
			return fmt.Errorf("%s:%d:%d was not a candidate of the dry run", s.File, s.Line, s.Column)
		}
		delete(want, s.key())
		if consistent := (before == statusRunnable && slices.Contains(executed, s.EngineStatus)) ||
			before == s.EngineStatus; !consistent {
			return fmt.Errorf("%s:%d:%d was %s in the dry run and %s in the run", s.File, s.Line, s.Column, before, s.EngineStatus)
		}
	}
	if len(want) > 0 {
		missing := make([]string, 0, len(want))
		for k := range want {
			missing = append(missing, k)
		}
		sort.Strings(missing)
		return fmt.Errorf("the run did not report %d candidate sites, for example %s", len(missing), missing[0])
	}
	return nil
}

// countSites counts sites by engine status, every status in countOrder present.
func countSites(sites []Site) map[string]int {
	counts := map[string]int{}
	for _, s := range countOrder {
		counts[s] = 0
	}
	for _, s := range sites {
		counts[s.EngineStatus]++
	}
	return counts
}

// summary is the short human form of a report.
func summary(r *Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "mutation measurement: %s\n", r.Verdict)
	for _, reason := range r.Reasons {
		fmt.Fprintf(&b, "  reason: %s\n", reason)
	}
	fmt.Fprintf(&b, "source: %s, dirty %t", r.Source.Revision, r.Source.Dirty)
	if len(r.Source.DirtyPaths) > 0 {
		fmt.Fprintf(&b, " (%s)", strings.Join(r.Source.DirtyPaths, ", "))
	}
	fmt.Fprintf(&b, ", checkout unchanged %t\n", r.Source.CheckoutUnchanged)
	fmt.Fprintf(&b, "go: %s, engine: %s %s %s sha256 %s\n", r.GoVersion, r.Engine.Name, r.Engine.Version, r.Engine.Archive, r.Engine.SHA256)
	fmt.Fprintf(&b, "target: %s, tests: %s, operator: %s\n", r.Target, r.TestedPackages, r.Operator)
	fmt.Fprintf(&b, "files: %s\n", strings.Join(r.Files, ", "))
	l := r.Limits
	fmt.Fprintf(&b, "limits: total %s, workers %d, test cpu %d, per-mutant minimum %s, coefficient %d\n",
		l.Total, l.Workers, l.TestCPU, l.TimeoutMin, l.TimeoutCoefficient)
	if r.Baseline != nil {
		fmt.Fprintf(&b, "baseline: %s, passed %t in %.3fs\n", r.Baseline.Command, r.Baseline.Passed, r.Baseline.ElapsedSeconds)
	}
	for _, s := range r.Sites {
		fmt.Fprintf(&b, "  %-11s %s:%d:%d\n", s.EngineStatus, s.File, s.Line, s.Column)
	}
	if r.Counts != nil {
		parts := make([]string, 0, len(countOrder))
		for _, s := range countOrder {
			parts = append(parts, fmt.Sprintf("%s %d", s, r.Counts[s]))
		}
		fmt.Fprintf(&b, "engine statuses: %s\n", strings.Join(parts, ", "))
	}
	fmt.Fprintf(&b, "elapsed: %.3fs, cleanup: %s\n", r.ElapsedSeconds, r.Cleanup)
	b.WriteString("KILLED is the engine's classification (a failing test exit), not a verified detection; LIVED sites are review candidates.\n")
	return b.String()
}
