package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// refusedWrite is the output of a write that the MON refused.
const refusedWrite = "Error EPERM: refused by the test\n"

// heldWrite holds its command until finish, as a native write that outlives
// its canceled caller.
type heldWrite struct {
	*poolFixtureContainer
	command string
	started chan struct{}
	release chan struct{}
}

func (ctr *heldWrite) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	command := clustertest.ModuleArgs(args)
	if ctr.started == nil || strings.Join(command, " ") != ctr.command {
		return ctr.poolFixtureContainer.Exec(ctx, args, opts...)
	}
	started := ctr.started
	ctr.started = nil
	ctr.Calls = append(ctr.Calls, command)
	close(started)
	select {
	case <-ctr.release:
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	return clustertest.Reply(args, 0, nil)
}

// interrupt runs call and cancels its context while the command runs.
func (ctr *heldWrite) interrupt(t *testing.T, call func(context.Context) error) error {
	t.Helper()
	started := make(chan struct{})
	ctr.started, ctr.release = started, make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	return call(ctx)
}

// finish applies the held command's change and lets its reply through.
func (ctr *heldWrite) finish(apply func()) {
	apply()
	close(ctr.release)
}

// poolOverrideWrites is one override of each kind on relocationFixture with
// its first native write, the pool listing after that write and the write of
// the restoration.
var poolOverrideWrites = map[string]struct {
	override                func(context.Context, *Pool) (*PoolPolicyOverrideHandle, error)
	write, changed, restore string
}{
	"quota": {
		func(ctx context.Context, p *Pool) (*PoolPolicyOverrideHandle, error) {
			return p.OverrideQuota(ctx, PoolQuota{MaxBytes: 100, MaxObjects: 10})
		},
		"osd pool set-quota fixture max_objects 10", `"quota_max_objects":10`, "osd pool set-quota fixture max_objects 4",
	},
	"replication": {
		func(ctx context.Context, p *Pool) (*PoolPolicyOverrideHandle, error) {
			return p.OverrideReplication(ctx, 2, 2)
		},
		"osd pool set fixture min_size 2", `"min_size":2`, "osd pool set fixture min_size 1",
	},
	"PG count": {
		func(ctx context.Context, p *Pool) (*PoolPolicyOverrideHandle, error) {
			return p.OverridePGCount(ctx, 16)
		},
		"osd pool set fixture pg_num 16", `"pg_num_target":16`, "osd pool set fixture pg_num 8",
	},
	"placement": {
		func(ctx context.Context, p *Pool) (*PoolPolicyOverrideHandle, error) {
			return p.OverridePlacement(ctx, PoolPlacement{DeviceClass: "ssd"})
		},
		"osd pool set fixture crush_rule " + ssdRule, `"crush_rule":4`, "osd pool set fixture crush_rule tc-fixture-replicated",
	},
}

var ssdRule = poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "osd", DeviceClass: "ssd"})

const poolDetail = "osd pool ls detail --format json"

// overrideFixture is relocationFixture with PG targets and the SSD rule.
func overrideFixture() *poolFixtureContainer {
	ctr := relocationFixture()
	ctr.Output[poolDetail] = strings.Replace(ctr.Output[poolDetail], `"pg_num":8`, `"pg_num":8,"pg_num_target":8,"pg_placement_num":8,"pg_placement_num_target":8,"pg_num_pending":8`, 1)
	ctr.Output["osd crush rule dump --format json"] = strings.TrimSuffix(relocationRules, "]") + `,{"rule_id":4,"rule_name":"` + ssdRule + `","steps":[{"op":"take","item_name":"default~ssd"},{"op":"choose_firstn","type":"osd","num":0},{"op":"emit"}]}]`
	return ctr
}

// applyPoolField replaces the field that changed names in the pool listing.
func applyPoolField(t *testing.T, ctr *poolFixtureContainer, changed string) {
	t.Helper()
	field, _, _ := strings.Cut(changed, ":")
	before := ctr.Output[poolDetail]
	ctr.Output[poolDetail] = regexp.MustCompile(field+`:\d+`).ReplaceAllString(before, changed)
	if ctr.Output[poolDetail] == before {
		t.Fatalf("the listing has no %s", field)
	}
}

func TestPoolOverrideRestoreSettlesInterruptedWrite(t *testing.T) {
	for name, tc := range poolOverrideWrites {
		t.Run(name, func(t *testing.T) {
			held := &heldWrite{poolFixtureContainer: overrideFixture(), command: tc.write}
			p := poolHandle(t, t.Context(), poolFixtureCluster(held, 3), "fixture")
			var h *PoolPolicyOverrideHandle
			err := held.interrupt(t, func(ctx context.Context) (err error) { h, err = tc.override(ctx, p); return err })
			if h == nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("interrupted override: handle=%v err=%v", h, err)
			}
			waiting, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			if err := h.Restore(waiting); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Restore under a running write: %v", err)
			}
			held.finish(func() { applyPoolField(t, held.poolFixtureContainer, tc.changed) })
			if err := h.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := policyMutations(held.poolFixtureContainer); len(got) < 2 || got[0] != tc.write || got[1] != tc.restore {
				t.Fatalf("writes %v, want %q then %q", got, tc.write, tc.restore)
			}
		})
	}
}

func TestPoolOverrideRestoreAfterRefusedWrite(t *testing.T) {
	for _, refusal := range []string{"Error ERANGE: too many PGs\n", "Error EBUSY: creating PGs\n", "Error ENOTSUP: erasure\n", "timed out\n"} {
		ctr := overrideFixture()
		cluster := poolFixtureCluster(ctr, 3)
		wait := cephConnectWait
		cephConnectWait = 0
		t.Cleanup(func() { cephConnectWait = wait })
		p := poolHandle(t, t.Context(), cluster, "fixture")
		ctr.Fail, ctr.FailReason = "osd pool set fixture pg_num 16", refusal
		h, err := p.OverridePGCount(t.Context(), 16)
		if h == nil || err == nil {
			t.Fatalf("%q: handle=%v err=%v", refusal, h, err)
		}
		if err := h.Restore(t.Context()); err != nil {
			t.Fatalf("%q blocks Restore: %v", refusal, err)
		}
	}
}

func TestPoolOverrideRestoreKeepsLostReply(t *testing.T) {
	ctr := overrideFixture()
	p := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture")
	ctr.Fail, ctr.FailReason = "osd pool set fixture pg_num 16", "Error ETIMEDOUT: no reply\n"
	h, err := p.OverridePGCount(t.Context(), 16)
	if h == nil || err == nil {
		t.Fatalf("lost reply: handle=%v err=%v", h, err)
	}
	for range 2 {
		if err := h.Restore(t.Context()); err == nil {
			t.Fatal("Restore returned nil although the write can still land")
		}
	}
}

func TestPoolOverrideRestoreAfterPoolRemoval(t *testing.T) {
	for name, tc := range poolOverrideWrites {
		for _, reused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s reused=%t", name, reused), func(t *testing.T) {
				ctr := overrideFixture()
				cluster := poolFixtureCluster(ctr, 3)
				p := poolHandle(t, t.Context(), cluster, "fixture")
				h, err := tc.override(t.Context(), p)
				if err != nil {
					t.Fatal(err)
				}
				applyPoolField(t, ctr, tc.changed)
				p.ident.removed = true
				present := ctr.Output[poolDetail]
				// The pool still exists while its listing cannot be read.
				ctr.Fail = poolDetail
				if err := h.Restore(t.Context()); err == nil {
					t.Fatal("an unread listing confirmed the removal")
				}
				ctr.Fail = ""
				ctr.Output[poolDetail] = "[]"
				if reused {
					ctr.Output[poolDetail] = strings.Replace(present, `"pool_id":7`, `"pool_id":8`, 1)
				}
				writes := len(policyMutations(ctr))
				if err := h.Restore(t.Context()); err != nil {
					t.Fatalf("Restore after the removal: %v", err)
				}
				if got := policyMutations(ctr); len(got) != writes {
					t.Fatalf("Restore wrote to another pool: %v", got[writes:])
				}
				if cluster.faults.tracks(h.state.token) {
					t.Fatal("the slot stays held")
				}
			})
		}
	}
}

func TestPoolOverrideRestoresPartialReplication(t *testing.T) {
	ctr := policyFixture("2", "1", "1")
	ctr.FailReason = refusedWrite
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
	ctr.FailReason = refusedWrite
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
	ctr.FailReason = refusedWrite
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
		ctr.FailReason = refusedWrite
		held := &heldWrite{poolFixtureContainer: ctr, command: "osd pool set fixture size 3"}
		cluster := poolFixtureCluster(held, 3)
		cluster.settings.poolMinSize = 1
		p := poolHandle(t, t.Context(), cluster, "fixture")
		ctr.Fail = "osd pool set fixture min_size 2"
		h, err := p.OverrideReplication(t.Context(), 2, 2)
		if h == nil || err == nil {
			t.Fatal("expected partial apply")
		}
		ctr.Output = policyFixture("2", "1", "1").Output
		ctr.Fail = ""
		if err := held.interrupt(t, h.Restore); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		// The size change commits after the caller gave up. Only the MON
		// default should be accepted as a third minimum.
		minimum := "1"
		if outside {
			minimum = "3"
		}
		held.finish(func() { ctr.Output = policyFixture("3", minimum, "1").Output })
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
	ctr.FailReason = refusedWrite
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
