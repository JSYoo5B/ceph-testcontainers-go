package ceph

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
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
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture size 3", ctr.Fail, "osd pool set fixture size 2", "osd pool set fixture min_size 1"}) {
		t.Fatal(got)
	}
}

func TestPoolOverrideRetriesAfterMONMinimumReset(t *testing.T) {
	ctr := policyFixture("3", "2", "1")
	cluster := poolFixtureCluster(ctr, 3)
	cluster.settings.poolMinSize = 1
	p := poolHandle(t, t.Context(), cluster, "fixture")
	ctr.Fail = "osd pool set fixture min_size 2"
	h, err := p.OverrideReplication(t.Context(), 2, 2)
	if h == nil || err == nil {
		t.Fatalf("partial apply: %v %v", h, err)
	}
	// The restore size request fails before committing. Keep the apply reset.
	ctr.Output = policyFixture("2", "1", "1").Output
	ctr.Fail = "osd pool set fixture size 3"
	if err := h.Restore(t.Context()); err == nil || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("size failure: %v", err)
	}
	ctr.Fail = "osd pool set fixture min_size 2"
	// Size now commits but the minimum fails.
	ctr.Output = policyFixture("2", "1", "1").Output
	if err := h.Restore(t.Context()); err == nil || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("partial restore: %v", err)
	}
	ctr.Output = policyFixture("3", "1", "1").Output
	ctr.Fail = ""
	if err := h.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	const minimum = "osd pool set fixture min_size 2"
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture size 2", minimum, "osd pool set fixture size 3", "osd pool set fixture size 3", minimum, minimum}) {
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
	// An outside pg_num target edit: pgp_num still holds the applied target
	// and goes back, then the slot is released.
	ctr.Output[detail] = pgProgressListing("7", "16", "24", "16", "16", "16")
	refusal := h.Restore(t.Context())
	if !errors.Is(refusal, ErrInvalidRequest) {
		t.Fatal(refusal)
	}
	ctr.Output[detail] = pgProgressListing("7", "16", "16", "16", "16", "16")
	copied := *h
	if err := copied.Restore(t.Context()); err != refusal {
		t.Fatalf("copy after displacement: %v", err)
	}
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture pg_num 16", "osd pool set fixture pgp_num 16", "osd pool set fixture pgp_num 8"}) {
		t.Fatal(got)
	}
	ctr.Output[detail] = pgProgressListing("7", "24", "24", "24", "24", "24")
	if next, err := p.OverridePGCount(t.Context(), 32); err != nil || next == nil {
		t.Fatalf("override after displacement: %v", err)
	}
}

func TestPoolOverrideQuotaOutsideEditReleasesSlot(t *testing.T) {
	ctr := policyFixture("2", "1", "1")
	const detail = "osd pool ls detail --format json"
	original := ctr.Output[detail]
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	h, err := p.OverrideQuota(t.Context(), PoolQuota{MaxBytes: 200, MaxObjects: 10})
	if err != nil {
		t.Fatal(err)
	}
	// The SUT changes max_objects; max_bytes still holds the applied limit.
	edited := strings.Replace(strings.Replace(original, `"quota_max_bytes":100`, `"quota_max_bytes":200`, 1), `"quota_max_objects":4`, `"quota_max_objects":20`, 1)
	ctr.Output[detail] = edited
	ctr.Fail = "osd pool set-quota fixture max_bytes 100"
	if err := h.Restore(t.Context()); err == nil || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("failed write-back: %v", err)
	}
	if _, err := p.OverrideQuota(t.Context(), PoolQuota{MaxObjects: 5}); err == nil {
		t.Fatal("a failed write-back released the slot")
	}
	ctr.Fail = ""
	refusal := h.Restore(t.Context())
	if !errors.Is(refusal, ErrInvalidRequest) {
		t.Fatal(refusal)
	}
	copied := *h
	if err := copied.Restore(t.Context()); err != refusal {
		t.Fatalf("copy after displacement: %v", err)
	}
	// The failed and the repeated write-back of max_bytes; max_objects stays at 20.
	want := []string{"osd pool set-quota fixture max_objects 10", "osd pool set-quota fixture max_bytes 200", "osd pool set-quota fixture max_bytes 100", "osd pool set-quota fixture max_bytes 100"}
	if got := policyMutations(ctr); !slices.Equal(got, want) {
		t.Fatal(got)
	}
	if next, err := p.OverrideQuota(t.Context(), PoolQuota{MaxObjects: 5}); err != nil || next == nil {
		t.Fatalf("override after displacement: %v", err)
	}
}

func TestPoolOverridePlacementRefusedBeforeWriteReservesNothing(t *testing.T) {
	ctr := relocationFixture()
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	h, err := p.OverridePlacement(t.Context(), PoolPlacement{FailureDomain: "host"})
	if h != nil || err == nil || !strings.Contains(err.Error(), "needs 2 owned host domains") || len(relocationMutations(ctr)) != 0 {
		t.Fatalf("domain-count refusal: handle=%v err=%v writes=%v", h, err, relocationMutations(ctr))
	}
	ctr.Output["osd crush dump --format json"] = `{"devices":[{"id":0,"class":"ssd"},{"id":1,"class":"ssd"},{"id":2,"class":"ssd"}],"buckets":[` +
		`{"id":-1,"name":"default","type_name":"root","items":[{"id":-2,"weight":1},{"id":-3,"weight":1}]},` +
		`{"id":-2,"name":"a","type_name":"host","items":[{"id":0,"weight":1}]},{"id":-3,"name":"b","type_name":"host","items":[{"id":1,"weight":1},{"id":2,"weight":1}]}]}`
	h, err = p.OverridePlacement(t.Context(), PoolPlacement{FailureDomain: "host"})
	if h == nil || err != nil {
		t.Fatalf("placement after the refusal: %v", err)
	}
	rule := poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "host"})
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture crush_rule " + rule}) {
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

// detailReadFailure fails one native pool detail read, counted from the
// first, and answers every other command from the canned table.
type detailReadFailure struct {
	*poolFixtureContainer
	failAt, reads int
}

func (ctr *detailReadFailure) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if strings.Join(clustertest.ModuleArgs(args), " ") == "osd pool ls detail --format json" {
		ctr.reads++
		if ctr.reads == ctr.failAt {
			return 0, nil, errors.New("injected pool detail read failure")
		}
	}
	return ctr.poolFixtureContainer.Exec(ctx, args, opts...)
}

func TestPoolOverrideFailedIdentityReadBeforeWriteReservesNothing(t *testing.T) {
	for name, override := range map[string]func(*Pool) (*PoolPolicyOverrideHandle, error){
		"placement": func(p *Pool) (*PoolPolicyOverrideHandle, error) {
			return p.OverridePlacement(t.Context(), PoolPlacement{DeviceClass: "ssd"})
		},
		"quota": func(p *Pool) (*PoolPolicyOverrideHandle, error) {
			return p.OverrideQuota(t.Context(), PoolQuota{MaxObjects: 10})
		},
	} {
		t.Run(name, func(t *testing.T) {
			// The admission reads the pool first; the second read is the
			// identity check before the first write.
			ctr := &detailReadFailure{poolFixtureContainer: relocationFixture(), failAt: 2}
			p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
			ctr.reads = 0
			h, err := override(p)
			// policyMutations covers set and set-quota, relocationMutations
			// rule creation.
			writes := func() int {
				return len(policyMutations(ctr.poolFixtureContainer)) + len(relocationMutations(ctr.poolFixtureContainer))
			}
			if h != nil || err == nil || !strings.Contains(err.Error(), "injected pool detail read failure") || writes() != 0 {
				t.Fatalf("failed identity read: handle=%v err=%v writes=%d", h, err, writes())
			}
			h, err = override(p)
			if h == nil || err != nil || writes() == 0 {
				t.Fatalf("retry after the failed read: handle=%v err=%v", h, err)
			}
		})
	}
}

func TestPoolOverrideReplicationSkipsSizeWriteBackWithoutDomains(t *testing.T) {
	ctr := policyFixture("3", "2", "1")
	const detail = "osd pool ls detail --format json"
	const crush = "osd crush dump --format json"
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	h, err := p.OverrideReplication(t.Context(), 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	// The SUT lowers min_size to 1 and the rule loses one eligible domain.
	ctr.Output[detail] = strings.Replace(strings.Replace(ctr.Output[detail], `"size":3`, `"size":2`, 1), `"min_size":2`, `"min_size":1`, 1)
	full := ctr.Output[crush]
	ctr.Output[crush] = `{"devices":[{"id":0,"class":"ssd"},{"id":1,"class":"ssd"}],"buckets":[{"id":-1,"name":"default","type_name":"root","items":[{"id":0,"weight":1},{"id":1,"weight":1}]}]}`
	ctr.Fail = crush
	if err := h.Restore(t.Context()); err == nil || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("failed domain lookup: %v", err)
	}
	if _, err := p.OverrideReplication(t.Context(), 2, 1); err == nil {
		t.Fatal("a failed domain lookup released the slot")
	}
	ctr.Fail = ""
	refusal := h.Restore(t.Context())
	if !errors.Is(refusal, ErrInvalidRequest) {
		t.Fatal(refusal)
	}
	if got := policyMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture size 2", "osd pool set fixture min_size 2"}) {
		t.Fatalf("size written back without enough domains: %v", got)
	}
	ctr.Output[crush] = full
	if next, err := p.OverrideReplication(t.Context(), 2, 1); err != nil || next == nil {
		t.Fatalf("override after displacement: %v", err)
	}
}

func TestPoolOverrideLostRestoreSizeReply(t *testing.T) {
	for _, outside := range []bool{false, true} {
		ctr := policyFixture("3", "2", "1")
		cluster := poolFixtureCluster(ctr, 3)
		cluster.settings.poolMinSize = 1
		p := poolHandle(t, t.Context(), cluster, "fixture")
		ctr.Fail = "osd pool set fixture min_size 2"
		h, err := p.OverrideReplication(t.Context(), 2, 2)
		if h == nil || err == nil {
			t.Fatal("expected partial apply")
		}
		ctr.Output = policyFixture("2", "1", "1").Output
		ctr.Fail = "osd pool set fixture size 3"
		if err := h.Restore(t.Context()); err == nil || errors.Is(err, ErrInvalidRequest) {
			t.Fatal(err)
		}
		// The size change committed despite the error. Only the MON
		// default should be accepted as a third minimum.
		minimum := "1"
		if outside {
			minimum = "3"
		}
		ctr.Output = policyFixture("3", minimum, "1").Output
		ctr.Fail = ""
		err = h.Restore(t.Context())
		got := policyMutations(ctr)
		if outside {
			if !errors.Is(err, ErrInvalidRequest) || len(got) != 3 {
				t.Fatalf("outside edit: %v %v", err, got)
			}
		} else if err != nil || len(got) != 4 || got[3] != "osd pool set fixture min_size 2" {
			t.Fatalf("lost size reply: %v %v", err, got)
		}
	}
}

func TestPoolOverridePreservesOutsideMinimumAcrossFailedWriteBack(t *testing.T) {
	ctr := policyFixture("3", "1", "1")
	cluster := poolFixtureCluster(ctr, 3)
	cluster.settings.poolMinSize = 1
	p := poolHandle(t, t.Context(), cluster, "fixture")
	h, err := p.OverrideReplication(t.Context(), 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctr.Output = policyFixture("2", "2", "1").Output
	ctr.Fail = "osd pool set fixture min_size 2"
	if err := h.Restore(t.Context()); err == nil || errors.Is(err, ErrInvalidRequest) {
		t.Fatal(err)
	}
	ctr.Output = policyFixture("3", "1", "1").Output
	ctr.Fail = ""
	err = h.Restore(t.Context())
	got := policyMutations(ctr)
	if !errors.Is(err, ErrInvalidRequest) || len(got) != 5 || got[4] != "osd pool set fixture min_size 2" {
		t.Fatalf("lost outside minimum: %v %v", err, got)
	}
}
