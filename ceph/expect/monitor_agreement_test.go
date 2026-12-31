package expect

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func localReport(name, state string, election uint64, quorum ...string) ceph.MonitorLocalStatus {
	return ceph.MonitorLocalStatus{FSID: healthFSID, Name: name, Generation: name + "/1", State: state, ElectionEpoch: election, MonMapEpoch: 3,
		Members: []string{"a", "b", "c"}, QuorumNames: append([]string{}, quorum...)}
}

func agreement(responders []string, quorum ...string) MonitorAgreement {
	return MonitorAgreement{FSID: healthFSID, MonMapEpoch: 3, Members: []string{"a", "b", "c"}, Responders: responders, Quorum: append([]string{}, quorum...)}
}

func TestMonitorAgreementVerdicts(t *testing.T) {
	ab, abc := []string{"a", "b"}, []string{"a", "b", "c"}
	leader, peon := localReport("a", "leader", 8, "a", "b"), localReport("b", "peon", 8, "b", "a")
	isolated := localReport("c", "electing", 11)
	change := func(r ceph.MonitorLocalStatus, edit func(*ceph.MonitorLocalStatus)) ceph.MonitorLocalStatus {
		edit(&r)
		return r
	}
	pinned := agreement(ab, "a", "b")
	pinned.Generations, pinned.PriorElectionEpoch = map[string]string{"b": "b/1"}, 7
	stale := pinned
	stale.PriorElectionEpoch = 8
	for _, tc := range []struct {
		name    string
		want    MonitorAgreement
		reports []ceph.MonitorLocalStatus
		reasons string
	}{
		{"formed", pinned, []ceph.MonitorLocalStatus{peon, leader}, "[]"},
		{"formed with an isolated responder", agreement(abc, "b", "a"), []ceph.MonitorLocalStatus{leader, peon, isolated}, "[]"},
		{"empty quorums in different elections", agreement([]string{"a", "c"}), []ceph.MonitorLocalStatus{localReport("a", "probing", 9), isolated}, "[]"},
		{"empty quorum expected but formed", agreement(ab), []ceph.MonitorLocalStatus{leader, localReport("b", "electing", 9)},
			"[mon.a quorum: want [], observed [a b] mon.a role: want neither leader nor peon, observed leader]"},
		{"empty quorum observed", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{leader, localReport("b", "electing", 8)},
			"[mon.b quorum: want [a b], observed [] mon.b role: want leader or peon, observed electing]"},
		{"missing peer", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{peon}, "[mon.a missing: want a report, observed none]"},
		{"no report", agreement(ab), nil, "[mon.a missing: want a report, observed none mon.b missing: want a report, observed none]"},
		{"mixed election", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{leader, change(peon, func(r *ceph.MonitorLocalStatus) { r.ElectionEpoch = 6 })},
			"[quorum members election-epoch: want one epoch, observed [a=8 b=6]]"},
		{"two leaders", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{leader, change(peon, func(r *ceph.MonitorLocalStatus) { r.State = "leader" })},
			"[quorum members leader: want one leader, observed [a b]]"},
		{"no leader", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{change(leader, func(r *ceph.MonitorLocalStatus) { r.State = "peon" }), peon},
			"[quorum members leader: want one leader, observed []]"},
		{"no new election", stale, []ceph.MonitorLocalStatus{leader, peon},
			"[mon.a election-not-advanced: want above 8, observed 8 mon.b election-not-advanced: want above 8, observed 8]"},
		{"rank reorder", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{leader, change(peon, func(r *ceph.MonitorLocalStatus) { r.Members = []string{"a", "c", "b"} })},
			"[mon.b members: want [a b c], observed [a c b]]"},
		{"monmap epoch", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{leader, change(peon, func(r *ceph.MonitorLocalStatus) { r.MonMapEpoch = 4 })},
			"[mon.b monmap-epoch: want 3, observed 4]"},
		{"restart", pinned, []ceph.MonitorLocalStatus{leader, change(peon, func(r *ceph.MonitorLocalStatus) { r.Generation = "b/2" })},
			"[mon.b generation: want b/1, observed b/2]"},
		{"foreign", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{leader, change(peon, func(r *ceph.MonitorLocalStatus) { r.FSID, r.State = healthOther, "leader" })},
			"[mon.b fsid: want " + healthFSID + ", observed " + healthOther + "]"},
		{"unselected responder", agreement(ab, "a", "b"), []ceph.MonitorLocalStatus{isolated, leader, peon}, "[mon.c unexpected: want no report, observed a report]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.want.Evaluate(tc.reports)
			if err != nil || fmt.Sprint(got.Mismatches) != tc.reasons || got.Matched != (tc.reasons == "[]") {
				t.Fatalf("matched=%t %v\nwant %s, err=%v", got.Matched, got.Mismatches, tc.reasons, err)
			}
			slices.Reverse(tc.reports)
			if again, err := tc.want.Evaluate(tc.reports); err != nil || !slices.Equal(again.Mismatches, got.Mismatches) {
				t.Fatalf("report order changed the result: %v %v", again, err)
			}
		})
	}
}

func TestMonitorAgreementRefusesInvalidExpectations(t *testing.T) {
	reports := []ceph.MonitorLocalStatus{localReport("a", "leader", 8, "a", "b"), localReport("b", "peon", 8, "a", "b")}
	for name, damage := range map[string]func(*MonitorAgreement){
		"fsid":                    func(e *MonitorAgreement) { e.FSID = "" },
		"monmap epoch":            func(e *MonitorAgreement) { e.MonMapEpoch = 0 },
		"members":                 func(e *MonitorAgreement) { e.Members = nil },
		"repeated member":         func(e *MonitorAgreement) { e.Members = []string{"a", "b", "b"} },
		"responders":              func(e *MonitorAgreement) { e.Responders = nil },
		"unknown responder":       func(e *MonitorAgreement) { e.Responders = []string{"a", "b", "d"} },
		"nil quorum":              func(e *MonitorAgreement) { e.Quorum = nil },
		"quorum member unasked":   func(e *MonitorAgreement) { e.Quorum = []string{"a", "b", "c"} },
		"minority":                func(e *MonitorAgreement) { e.Quorum = []string{"a"} },
		"election without quorum": func(e *MonitorAgreement) { e.Quorum, e.PriorElectionEpoch = []string{}, 4 },
		"empty generation":        func(e *MonitorAgreement) { e.Generations = map[string]string{"a": ""} },
		"unasked generation":      func(e *MonitorAgreement) { e.Generations = map[string]string{"c": "c/1"} },
	} {
		t.Run(name, func(t *testing.T) {
			e := agreement([]string{"a", "b"}, "a", "b")
			damage(&e)
			if got, err := e.Evaluate(reports); !errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}

func TestMonitorAgreementRefusesMalformedReports(t *testing.T) {
	for name, damage := range map[string]func(*ceph.MonitorLocalStatus){
		"duplicate responder": func(r *ceph.MonitorLocalStatus) { r.Name = "a" },
		"no name":             func(r *ceph.MonitorLocalStatus) { r.Name = "" },
		"no fsid":             func(r *ceph.MonitorLocalStatus) { r.FSID = "" },
		"blank state":         func(r *ceph.MonitorLocalStatus) { r.State = "  " },
		"blank member":        func(r *ceph.MonitorLocalStatus) { r.Members = []string{"a", "b", " "} },
		"blank name":          func(r *ceph.MonitorLocalStatus) { r.Name = " " },
		"no state":            func(r *ceph.MonitorLocalStatus) { r.State = "" },
		"no members":          func(r *ceph.MonitorLocalStatus) { r.Members = nil },
		"repeated member":     func(r *ceph.MonitorLocalStatus) { r.Members = []string{"a", "b", "a"} },
		"nil quorum":          func(r *ceph.MonitorLocalStatus) { r.QuorumNames = nil },
		"foreign quorum name": func(r *ceph.MonitorLocalStatus) { r.QuorumNames = []string{"d"} },
		"repeated quorum":     func(r *ceph.MonitorLocalStatus) { r.QuorumNames = []string{"b", "b"} },
	} {
		t.Run(name, func(t *testing.T) {
			// Empty local quorums, so that only the damage can refuse them.
			reports := []ceph.MonitorLocalStatus{localReport("a", "probing", 8), localReport("b", "probing", 9)}
			damage(&reports[1])
			if got, err := agreement([]string{"a", "b"}).Evaluate(reports); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}

func TestMonitorAgreementKeepsNoAliasOfCallerData(t *testing.T) {
	e := agreement([]string{"a", "b"})
	e.Generations = map[string]string{"a": "a/1"}
	reports := []ceph.MonitorLocalStatus{localReport("a", "probing", 8), localReport("b", "probing", 9)}
	got, err := e.Evaluate(reports)
	if err != nil || !got.Matched || got.Observed[0].QuorumNames == nil || got.Expectation.Quorum == nil {
		t.Fatalf("explicit empty quorums: %+v %v", got, err)
	}
	e.Members[0], e.Responders[0], reports[0].Members[0], reports[1].Name = "x", "x", "x", "x"
	maps.Copy(e.Generations, map[string]string{"a": "x"})
	if got.Expectation.Members[0] != "a" || got.Expectation.Responders[0] != "a" || got.Expectation.Generations["a"] != "a/1" || got.Observed[0].Members[0] != "a" || got.Observed[1].Name != "b" {
		t.Fatalf("the result shares caller data: %+v", got)
	}
}
