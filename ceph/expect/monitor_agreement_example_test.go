package expect_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
)

// Two monitors cut off from a five-monitor cluster both report no quorum.
// That says nothing about the other three, which still have one.
func ExampleMonitorAgreement_Evaluate() {
	const fsid = "44444444-4444-4444-8444-444444444444"
	members := []string{"a", "b", "c", "d", "e"}
	report := func(name, state string, election uint64, quorum ...string) ceph.MonitorLocalStatus {
		return ceph.MonitorLocalStatus{FSID: fsid, Name: name, State: state, ElectionEpoch: election, MonMapEpoch: 1,
			Members: members, QuorumNames: append([]string{}, quorum...)}
	}
	isolated := []ceph.MonitorLocalStatus{report("a", "probing", 6), report("b", "electing", 9)}
	want := expect.MonitorAgreement{FSID: fsid, MonMapEpoch: 1, Members: members, Responders: []string{"a", "b"}, Quorum: []string{}}
	result, err := want.Evaluate(isolated)
	if err != nil {
		panic(err) // invalid expectation or malformed report: no verdict
	}
	fmt.Println("a and b report no quorum:", result.Matched)

	want.Responders = members
	result, err = want.Evaluate(append(isolated,
		report("c", "leader", 10, "c", "d", "e"), report("d", "peon", 10, "c", "d", "e")))
	if err != nil {
		panic(err)
	}
	fmt.Println("no monitor has a quorum:", result.Matched)
	for _, m := range result.Mismatches {
		fmt.Println(m)
	}
	// Output:
	// a and b report no quorum: true
	// no monitor has a quorum: false
	// mon.c quorum: want [], observed [c d e]
	// mon.c role: want neither leader nor peon, observed leader
	// mon.d quorum: want [], observed [c d e]
	// mon.d role: want neither leader nor peon, observed peon
	// mon.e missing: want a report, observed none
}
