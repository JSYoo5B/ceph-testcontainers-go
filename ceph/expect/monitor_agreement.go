package expect

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// MonitorAgreement states what a set of local monitor reports, one
// ceph.MonitorLocalStatus for each responder, must agree on. Unlike Monitors,
// which reads one quorum_status answer, it can be evaluated while no quorum
// serves the management path.
//
// FSID, MonMapEpoch and Members pin the cluster and the monmap. Members is
// indexed by rank, as ceph.MonitorLocalStatus reports it. Responders names
// the monitors that must report, each exactly once. Generations, when set,
// pins the ceph.MonitorLocalStatus.Generation of the named responders, so a
// restart under the same name does not pass.
//
// Quorum names the monitors that must form the quorum, in any order. Every
// one of them must be a responder. Each must report exactly this quorum, all
// in one election epoch, one as the leader and the others as peons.
// PriorElectionEpoch, when nonzero, is an earlier election epoch that theirs
// must exceed. Responders outside Quorum must report an empty quorum and
// neither role. Their election epochs are not compared.
//
// An empty non-nil Quorum requires that of every responder. A match then
// says only what the selected monitors saw: isolated monitors report no
// quorum while the others keep one. Nil is invalid.
//
// The reports carry no collection time and are no simultaneous snapshot.
// Repeat the collection over a window and check clients separately before
// concluding that the cluster had an outage.
type MonitorAgreement struct {
	FSID               string
	MonMapEpoch        uint64
	Members            []string
	Responders         []string
	Generations        map[string]string
	Quorum             []string
	PriorElectionEpoch uint64
}

// MonitorAgreementReason names why local monitor reports do not satisfy a
// MonitorAgreement.
type MonitorAgreementReason string

// The reasons a MonitorAgreementEvaluation reports.
const (
	// MonitorAgreementMissing means that a responder has no report. Nothing
	// is inferred about it.
	MonitorAgreementMissing MonitorAgreementReason = "missing"
	// MonitorAgreementUnexpected means that a report comes from a monitor
	// outside Responders. Its content is not compared.
	MonitorAgreementUnexpected MonitorAgreementReason = "unexpected"
	// MonitorAgreementFSID means that a report belongs to another cluster.
	// Its other fields are not compared.
	MonitorAgreementFSID MonitorAgreementReason = "fsid"
	// MonitorAgreementMonMapEpoch means that a responder has another monmap
	// epoch.
	MonitorAgreementMonMapEpoch MonitorAgreementReason = "monmap-epoch"
	// MonitorAgreementMembers means that a responder has another monmap
	// membership or rank order.
	MonitorAgreementMembers MonitorAgreementReason = "members"
	// MonitorAgreementGeneration means that a responder is another process
	// than the pinned one.
	MonitorAgreementGeneration MonitorAgreementReason = "generation"
	// MonitorAgreementQuorum means that a responder reports another quorum.
	MonitorAgreementQuorum MonitorAgreementReason = "quorum"
	// MonitorAgreementRole means that a responder's state is not the role
	// that its place inside or outside the quorum requires.
	MonitorAgreementRole MonitorAgreementReason = "role"
	// MonitorAgreementElectionNotAdvanced means that a quorum member reports
	// an election epoch that does not exceed PriorElectionEpoch.
	MonitorAgreementElectionNotAdvanced MonitorAgreementReason = "election-not-advanced"
	// MonitorAgreementElectionEpoch means that the quorum members report
	// different election epochs.
	MonitorAgreementElectionEpoch MonitorAgreementReason = "election-epoch"
	// MonitorAgreementLeader means that the quorum members report several
	// leaders, or none although all of them reported.
	MonitorAgreementLeader MonitorAgreementReason = "leader"
)

// MonitorAgreementMismatch is one failed condition. Name is the responder,
// empty for MonitorAgreementElectionEpoch and MonitorAgreementLeader, whose
// Observed names each responder. Want and Observed are the compared values
// as text.
type MonitorAgreementMismatch struct {
	Reason         MonitorAgreementReason
	Name           string
	Want, Observed string
}

// String names the responder, the reason and the compared values.
func (m MonitorAgreementMismatch) String() string {
	target := "quorum members"
	if m.Name != "" {
		target = "mon." + m.Name
	}
	return fmt.Sprintf("%s %s: want %s, observed %s", target, m.Reason, m.Want, m.Observed)
}

// MonitorAgreementEvaluation is the result of evaluating one set of local
// reports. Expectation and Observed are deep copies of what was evaluated.
// Mismatches list the responders in rank order, each one's reasons in the
// order of the reason constants, then unexpected reports by name, then the
// conditions across the quorum members. Matched means there are none.
type MonitorAgreementEvaluation struct {
	Expectation MonitorAgreement
	Observed    []ceph.MonitorLocalStatus
	Mismatches  []MonitorAgreementMismatch
	Matched     bool
}

// String summarizes the expectation and at most eight mismatches.
func (e MonitorAgreementEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "mons %v want quorum %v at monmap %d in %d reports: ", e.Expectation.Responders, e.Expectation.Quorum, e.Expectation.MonMapEpoch, len(e.Observed))
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks reports that ceph.MonitorContainer.LocalStatus returned
// against the expectation. It reads only its arguments: no query, wait or
// retry. A mismatch is a result; an error means no verdict. An expectation
// without a valid FSID, monmap epoch, members, responders or non-nil Quorum,
// an empty or repeated name, a responder outside Members, a quorum member
// outside Responders, a quorum that is not a majority of Members, a
// generation that is empty or of no responder, and a PriorElectionEpoch with
// an empty Quorum are ceph.ErrInvalidRequest. A report without a valid FSID,
// name, state, members or non-nil quorum list, with a repeated member or
// quorum name or a quorum name outside its members, and two reports of one
// monitor are malformed observations. The result shares no slice or map with
// its arguments.
//
//purpose:observation
func (e MonitorAgreement) Evaluate(reports []ceph.MonitorLocalStatus) (MonitorAgreementEvaluation, error) {
	if err := e.validate(); err != nil {
		return MonitorAgreementEvaluation{}, err
	}
	byName, err := localReports(reports)
	if err != nil {
		return MonitorAgreementEvaluation{}, err
	}
	r := MonitorAgreementEvaluation{Expectation: e.clone(), Observed: cloneLocalReports(reports)}
	var formed []ceph.MonitorLocalStatus
	for _, name := range e.Members {
		if !slices.Contains(e.Responders, name) {
			continue
		}
		report, ok := byName[name]
		if !ok {
			r.add(MonitorAgreementMissing, name, "a report", "none")
			continue
		}
		if r.checkReport(report) && slices.Contains(e.Quorum, name) {
			formed = append(formed, report)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		if !slices.Contains(e.Responders, name) {
			r.add(MonitorAgreementUnexpected, name, "no report", "a report")
		}
	}
	if len(e.Quorum) > 0 {
		r.checkElection(formed)
	}
	r.Matched = len(r.Mismatches) == 0
	return r, nil
}

func (r *MonitorAgreementEvaluation) add(reason MonitorAgreementReason, name, want, observed string) {
	r.Mismatches = append(r.Mismatches, MonitorAgreementMismatch{Reason: reason, Name: name, Want: want, Observed: observed})
}

// checkReport compares one responder's own fields and returns whether the
// report belongs to the pinned cluster.
func (r *MonitorAgreementEvaluation) checkReport(report ceph.MonitorLocalStatus) bool {
	e, name := r.Expectation, report.Name
	want, _ := nativeUUID(e.FSID)
	if got, _ := nativeUUID(report.FSID); got != want {
		r.add(MonitorAgreementFSID, name, e.FSID, report.FSID)
		return false
	}
	if report.MonMapEpoch != e.MonMapEpoch {
		r.add(MonitorAgreementMonMapEpoch, name, strconv.FormatUint(e.MonMapEpoch, 10), strconv.FormatUint(report.MonMapEpoch, 10))
	}
	if !slices.Equal(report.Members, e.Members) {
		r.add(MonitorAgreementMembers, name, fmt.Sprint(e.Members), fmt.Sprint(report.Members))
	}
	if pinned, ok := e.Generations[name]; ok && report.Generation != pinned {
		r.add(MonitorAgreementGeneration, name, pinned, expectfmt.QuoteEmpty(report.Generation))
	}
	inQuorum := slices.Contains(e.Quorum, name)
	quorum := []string{}
	if inQuorum {
		quorum = e.Quorum
	}
	if !slices.Equal(slices.Sorted(slices.Values(report.QuorumNames)), slices.Sorted(slices.Values(quorum))) {
		r.add(MonitorAgreementQuorum, name, fmt.Sprint(quorum), fmt.Sprint(report.QuorumNames))
	}
	if serving := report.State == "leader" || report.State == "peon"; serving != inQuorum {
		role := "neither leader nor peon"
		if inQuorum {
			role = "leader or peon"
		}
		r.add(MonitorAgreementRole, name, role, report.State)
	}
	if inQuorum && e.PriorElectionEpoch != 0 && report.ElectionEpoch <= e.PriorElectionEpoch {
		r.add(MonitorAgreementElectionNotAdvanced, name, fmt.Sprintf("above %d", e.PriorElectionEpoch), strconv.FormatUint(report.ElectionEpoch, 10))
	}
	return true
}

// checkElection compares the reports of the expected quorum members, in rank
// order, with each other.
func (r *MonitorAgreementEvaluation) checkElection(formed []ceph.MonitorLocalStatus) {
	var leaders, elections []string
	same := true
	for _, report := range formed {
		if report.State == "leader" {
			leaders = append(leaders, report.Name)
		}
		elections = append(elections, fmt.Sprintf("%s=%d", report.Name, report.ElectionEpoch))
		same = same && report.ElectionEpoch == formed[0].ElectionEpoch
	}
	if !same {
		r.add(MonitorAgreementElectionEpoch, "", "one epoch", fmt.Sprint(elections))
	}
	// With a report missing, that monitor may be the leader.
	if len(leaders) > 1 || len(leaders) == 0 && len(formed) == len(r.Expectation.Quorum) {
		r.add(MonitorAgreementLeader, "", "one leader", fmt.Sprint(leaders))
	}
}

func (e MonitorAgreement) validate() error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: MON agreement "+format, append([]any{ceph.ErrInvalidRequest}, args...)...)
	}
	if _, ok := nativeUUID(e.FSID); !ok {
		return invalid("pins no valid FSID")
	}
	switch {
	case e.MonMapEpoch == 0:
		return invalid("pins no monmap epoch")
	case len(e.Members) == 0:
		return invalid("pins no members")
	case len(e.Responders) == 0:
		return invalid("selects no responder")
	case e.Quorum == nil:
		return invalid("states no quorum: use an empty non-nil list for none")
	case len(e.Quorum) == 0 && e.PriorElectionEpoch != 0:
		return invalid("wants a new election without a quorum")
	case len(e.Quorum) > 0 && 2*len(e.Quorum) <= len(e.Members):
		return invalid("wants a quorum of %d among %d members, which is not a majority", len(e.Quorum), len(e.Members))
	}
	for _, list := range []struct {
		what          string
		names, within []string
	}{{"members", e.Members, e.Members}, {"responders", e.Responders, e.Members}, {"quorum", e.Quorum, e.Responders}} {
		if err := uniqueNames("MON", list.what, list.names); err != nil {
			return err
		}
		for _, name := range list.names {
			if !slices.Contains(list.within, name) {
				return invalid("lists mon.%s in the %s but not among %v", name, list.what, list.within)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(e.Generations)) {
		if e.Generations[name] == "" || !slices.Contains(e.Responders, name) {
			return invalid("pins an empty generation or one of no responder for mon.%s", name)
		}
	}
	return nil
}

// localReports indexes well-formed reports by responder.
func localReports(reports []ceph.MonitorLocalStatus) (map[string]ceph.MonitorLocalStatus, error) {
	byName := make(map[string]ceph.MonitorLocalStatus, len(reports))
	for _, report := range reports {
		malformed := func(problem string) (map[string]ceph.MonitorLocalStatus, error) {
			return nil, fmt.Errorf("malformed local report of mon %q: %s", report.Name, problem)
		}
		if strings.TrimSpace(report.Name) == "" {
			return malformed("no responder name")
		}
		if _, dup := byName[report.Name]; dup {
			return malformed("reported twice")
		}
		if _, ok := nativeUUID(report.FSID); !ok {
			return malformed("no valid FSID")
		}
		if strings.TrimSpace(report.State) == "" || len(report.Members) == 0 {
			return malformed("no state or members")
		}
		if report.QuorumNames == nil {
			return malformed("no quorum list")
		}
		members := make(map[string]bool, len(report.Members))
		for _, name := range report.Members {
			if strings.TrimSpace(name) == "" || members[name] {
				return malformed("a member is blank or repeated")
			}
			members[name] = true
		}
		quorum := make(map[string]bool, len(report.QuorumNames))
		for _, name := range report.QuorumNames {
			if !members[name] || quorum[name] {
				return malformed("a quorum name is outside the members or repeated")
			}
			quorum[name] = true
		}
		byName[report.Name] = report
	}
	return byName, nil
}

func (e MonitorAgreement) clone() MonitorAgreement {
	e.Members, e.Responders, e.Quorum = slices.Clone(e.Members), slices.Clone(e.Responders), slices.Clone(e.Quorum)
	e.Generations = maps.Clone(e.Generations)
	return e
}

func cloneLocalReports(reports []ceph.MonitorLocalStatus) []ceph.MonitorLocalStatus {
	reports = slices.Clone(reports)
	for i := range reports {
		reports[i].Members = slices.Clone(reports[i].Members)
		reports[i].QuorumNames = slices.Clone(reports[i].QuorumNames)
	}
	return reports
}
