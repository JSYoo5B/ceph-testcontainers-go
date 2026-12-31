package integration_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// majorityAgreement evaluates local reports of every member against the
// monmap and the processes of one baseline.
type majorityAgreement struct {
	collect func(*testing.T) []ceph.MonitorLocalStatus
	want    expect.MonitorAgreement
}

func newMajorityAgreement(t *testing.T, ctx context.Context, cluster *ceph.Container, monitors []*ceph.MonitorContainer, b *majorityBaseline, query time.Duration) *majorityAgreement {
	t.Helper()
	status, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	a := &majorityAgreement{want: expect.MonitorAgreement{FSID: b.FSID, MonMapEpoch: uint64(b.MonMapEpoch), Generations: map[string]string{}}}
	for _, mon := range status.MonMap.Mons {
		a.want.Members = append(a.want.Members, mon.Name)
	}
	a.want.Responders = a.want.Members
	a.collect = func(t *testing.T) []ceph.MonitorLocalStatus {
		t.Helper()
		var reports []ceph.MonitorLocalStatus
		for _, mon := range monitors {
			sampleCtx, done := context.WithTimeout(ctx, query)
			report, err := mon.LocalStatus(sampleCtx)
			done()
			if err != nil {
				t.Fatal(err)
			}
			reports = append(reports, report)
		}
		return reports
	}
	for _, report := range a.collect(t) {
		a.want.Generations[report.Name] = report.Generation
	}
	return a
}

func (a *majorityAgreement) match(t *testing.T, step string, want expect.MonitorAgreement, reports []ceph.MonitorLocalStatus) {
	t.Helper()
	result, err := want.Evaluate(reports)
	if err != nil {
		t.Fatal(step, err)
	}
	t.Logf("MON_LOSS_CLIENT_AGREEMENT %s %s", step, result)
	if !result.Matched {
		t.Fatalf("%s: local reports disagree: %v", step, result.Mismatches)
	}
}

// formed requires every member to report, quorum to agree on one election
// after prior, and the others to report no quorum.
func (a *majorityAgreement) formed(t *testing.T, step string, quorum []string, prior uint64) {
	t.Helper()
	want := a.want
	want.Quorum, want.PriorElectionEpoch = quorum, prior
	a.match(t, step, want, a.collect(t))
}

// lost requires every member to report no quorum.
func (a *majorityAgreement) lost(t *testing.T) {
	t.Helper()
	want := a.want
	want.Quorum = []string{}
	a.match(t, "majority-loss", want, a.collect(t))
}

// isolatedPair shows, while the other members have a quorum, that the two
// isolated ones report none. Their reports alone satisfy an expectation of
// themselves, never one of the cluster.
func (a *majorityAgreement) isolatedPair(t *testing.T, pair []string) {
	t.Helper()
	all := a.collect(t)
	two := slices.DeleteFunc(slices.Clone(all), func(r ceph.MonitorLocalStatus) bool { return !slices.Contains(pair, r.Name) })
	want := a.want
	want.Quorum, want.Responders, want.Generations = []string{}, pair, nil
	a.match(t, "isolated-pair", want, two)

	want.Responders = a.want.Members
	for name, reports := range map[string][]ceph.MonitorLocalStatus{"two reports": two, "every report": all} {
		result, err := want.Evaluate(reports)
		if err != nil || result.Matched {
			t.Fatalf("%s passed for a cluster-wide loss while a quorum exists: %v %v", name, result, err)
		}
		reason := expect.MonitorAgreementMissing
		if len(reports) == len(all) {
			reason = expect.MonitorAgreementQuorum
		}
		differing := 0
		for _, m := range result.Mismatches {
			if m.Reason == reason && !slices.Contains(pair, m.Name) {
				differing++
			}
		}
		if differing != len(all)-len(pair) {
			t.Fatalf("%s: %d members with reason %s: %v", name, differing, reason, result.Mismatches)
		}
	}
	want.Responders, want.Quorum = pair, a.want.Members
	if _, err := want.Evaluate(two); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a quorum was accepted without evidence from its members: %v", err)
	}
}
