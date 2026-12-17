package ceph

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestPoolOverrideRestoresPartialReplication(t *testing.T) {
	ctr := policyFixture("2", "1", "1")
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	ctr.Fail = "osd pool set fixture min_size 2"
	h, err := p.OverrideReplication(t.Context(), 3, 2)
	if err == nil || h == nil {
		t.Fatalf("partial write: %v %v", h, err)
	}
	copied := *h
	ctr.Output = policyFixture("3", "1", "1").Output
	if err := copied.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture size 3", ctr.Fail, "osd pool set fixture size 2"}) {
		t.Fatal(got)
	}
}

func TestPoolOverridePGTargets(t *testing.T) {
	ctr := relocationFixture()
	const detail = "osd pool ls detail --format json"
	ctr.Output[detail] = pgProgressListing("7", "8", "8", "8", "8", "8")
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	h, err := p.OverridePGCount(t.Context(), 16)
	if err != nil {
		t.Fatal(err)
	}
	ctr.Output[detail] = pgProgressListing("7", "16", "24", "16", "16", "24")
	if err := h.Restore(t.Context()); !errors.Is(err, ErrInvalidRequest) || len(policyMutations(ctr)) != 2 {
		t.Fatal(err, policyMutations(ctr))
	}
	ctr.Output[detail] = pgProgressListing("7", "16", "16", "16", "16", "16")
	if err := h.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture pg_num 16", "osd pool set fixture pgp_num 16", "osd pool set fixture pg_num 8", "osd pool set fixture pgp_num 8"}) {
		t.Fatal(got)
	}
}

func TestPoolOverrideOriginalRule(t *testing.T) {
	ctr := relocationFixture()
	const detail = "osd pool ls detail --format json"
	const dump = "osd crush rule dump --format json"
	rule := poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "osd", DeviceClass: "ssd"})
	ctr.Output[dump] = strings.TrimSuffix(relocationRules, "]") + `,{"rule_id":4,"rule_name":"` + rule + `","steps":[{"op":"take","item_name":"default~ssd"},{"op":"choose_firstn","type":"osd","num":0},{"op":"emit"}]}]`
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	h, err := p.OverridePlacement(t.Context(), PoolPlacement{DeviceClass: "ssd"})
	if err != nil {
		t.Fatal(err)
	}
	ctr.Output[detail] = strings.Replace(ctr.Output[detail], "crush_rule\":3", "crush_rule\":4", 1)
	if err := h.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture crush_rule " + rule, "osd pool set fixture crush_rule tc-fixture-replicated"}) {
		t.Fatal(got)
	}
}

func TestPoolOverrideRejectsUnrestorableReplication(t *testing.T) {
	ctr := policyFixture("4", "2", "1")
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	h, err := p.OverrideReplication(t.Context(), 3, 2)
	if h != nil || err == nil || !strings.Contains(err.Error(), "needs 4 owned") || len(policyMutations(ctr)) != 0 {
		t.Fatalf("unrestorable baseline: handle=%v err=%v writes=%v", h, err, policyMutations(ctr))
	}
	// The one-way setter may still repair an undersized pool.
	if err := p.SetReplication(t.Context(), 3, 2); err != nil {
		t.Fatal(err)
	}
}
