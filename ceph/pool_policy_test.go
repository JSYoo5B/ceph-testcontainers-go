package ceph

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func policyFixture(size, minSize, kind string) *poolFixtureContainer {
	return &poolFixtureContainer{Output: map[string]string{
		"osd pool ls detail --format json":  `[{"pool_id":7,"pool_name":"fixture","type":` + kind + `,"size":` + size + `,"min_size":` + minSize + `,"pg_num":8,"crush_rule":3,"quota_max_bytes":100,"quota_max_objects":4,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":""}]`,
		"osd crush rule dump --format json": `[{"rule_id":3,"rule_name":"tc-fixture-replicated","steps":[{"op":"take","item_name":"default"},{"op":"chooseleaf_firstn","type":"osd","num":0},{"op":"emit"}]}]`,
		"osd crush dump --format json":      `{"devices":[{"id":0,"class":"ssd"},{"id":1,"class":"ssd"},{"id":2,"class":"ssd"}],"buckets":[{"id":-1,"name":"default","type_name":"root","items":[{"id":0,"weight":1},{"id":1,"weight":1},{"id":2,"weight":1}]}]}`,
	}}
}

func policyMutations(ctr *poolFixtureContainer) []string {
	var result []string
	for _, args := range ctr.Calls {
		if slices.Contains(args, "set") || slices.Contains(args, "set-quota") {
			result = append(result, strings.Join(args, " "))
		}
	}
	return result
}

func TestPoolPolicyValidatesBeforeMutation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size, min int
	}{{"--option", 2, 1}, {"fixture", 0, 1}, {"fixture", 2, 3}} {
		ctr := policyFixture("2", "1", "1")
		if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), tc.name).SetReplication(t.Context(), tc.size, tc.min); err == nil || len(ctr.Calls) != 0 {
			t.Fatal("invalid policy reached native CLI")
		}
	}
	for _, tc := range []struct {
		kind string
		osds int
		want string
	}{{"1", 1, "needs 3 owned osd domains"}, {"3", 3, "replication policy requires a replicated pool"}} {
		ctr := policyFixture("2", "1", tc.kind)
		if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, tc.osds), "fixture").SetReplication(t.Context(), 3, 2); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), tc.want) || len(policyMutations(ctr)) != 0 {
			t.Fatalf("pool type %s with %d OSDs: %v, want %q", tc.kind, tc.osds, err, tc.want)
		}
	}
}

func TestPoolReplicationWritesMinimumAfterSizeReset(t *testing.T) {
	for _, tc := range []struct {
		oldSize, oldMin string
		size, min       int
		want            []string
	}{
		{"2", "1", 3, 2, []string{"osd pool set fixture size 3", "osd pool set fixture min_size 2"}},
		{"3", "3", 2, 2, []string{"osd pool set fixture size 2", "osd pool set fixture min_size 2"}},
		{"3", "2", 2, 2, []string{"osd pool set fixture size 2", "osd pool set fixture min_size 2"}},
		{"3", "2", 2, 1, []string{"osd pool set fixture size 2", "osd pool set fixture min_size 1"}},
		{"3", "2", 3, 1, []string{"osd pool set fixture min_size 1"}},
		{"3", "2", 3, 2, nil},
		{"2", "2", 1, 1, []string{"osd pool set fixture size 1 --yes-i-really-mean-it", "osd pool set fixture min_size 1"}},
	} {
		ctr := policyFixture(tc.oldSize, tc.oldMin, "1")
		if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetReplication(t.Context(), tc.size, tc.min); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(policyMutations(ctr), tc.want) {
			t.Fatalf("unsafe policy order: %v", policyMutations(ctr))
		}
	}
}

func TestPoolPolicyPartialFailureDoesNotRollback(t *testing.T) {
	ctr := policyFixture("2", "1", "1")
	ctr.Fail = "osd pool set fixture min_size 2"
	if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetReplication(t.Context(), 3, 2); err == nil {
		t.Fatal("failure ignored")
	}
	if !slices.Equal(policyMutations(ctr), []string{"osd pool set fixture size 3", ctr.Fail}) {
		t.Fatal("partial change rolled back/continued")
	}
	ctr = policyFixture("2", "1", "1")
	ctr.Fail = "osd pool set-quota fixture max_objects 0"
	if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetQuota(t.Context(), PoolQuota{}); err == nil || len(policyMutations(ctr)) != 1 {
		t.Fatal("quota failure continued")
	}
}

func TestPoolQuotaZeroClearsBothLimitsAndStatusIncludesNativeIDs(t *testing.T) {
	ctr := policyFixture("2", "1", "1")
	cluster := poolFixtureCluster(ctr, 3)
	state, err := poolHandle(t, t.Context(), cluster, "fixture").Status(t.Context())
	if err != nil || state.ID != 7 || state.Quota.MaxBytes != 100 || state.Quota.MaxObjects != 4 {
		t.Fatalf("invalid native snapshot: %+v %v", state, err)
	}
	if err := poolHandle(t, t.Context(), cluster, "fixture").SetQuota(t.Context(), PoolQuota{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(policyMutations(ctr), []string{"osd pool set-quota fixture max_objects 0", "osd pool set-quota fixture max_bytes 0"}) {
		t.Fatal("zero quota did not clear both settings")
	}
	ctr.Output["osd pool ls detail --format json"] = "null"
	if _, err := cluster.pools(t.Context()); err == nil {
		t.Fatal("malformed listing accepted")
	}
}

func TestPoolNativeIdentityRequiresPoolIDField(t *testing.T) {
	base := `{"pool_id":7,"pool_name":"fixture","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}`
	for name, data := range map[string]string{
		"old wrong field":       "[" + strings.Replace(base, `"pool_id"`, `"pool"`, 1) + "]",
		"missing identity":      "[" + strings.Replace(base, `"pool_id":7,`, "", 1) + "]",
		"null identity":         "[" + strings.Replace(base, `"pool_id":7`, `"pool_id":null`, 1) + "]",
		"duplicate native id":   "[" + base + "," + strings.Replace(base, "fixture", "another", 1) + "]",
		"duplicate native name": "[" + base + "," + strings.Replace(base, `"pool_id":7`, `"pool_id":8`, 1) + "]",
	} {
		t.Run(name, func(t *testing.T) {
			ctr := policyFixture("2", "1", "1")
			ctr.Output["osd pool ls detail --format json"] = data
			if _, err := poolFixtureCluster(ctr, 3).pools(t.Context()); err == nil {
				t.Fatal("unknown or ambiguous native pool identity accepted")
			}
		})
	}
}

type replacedPoolFixture struct {
	*poolFixtureContainer
	reads int
}

func (ctr *replacedPoolFixture) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if slices.Contains(args, "detail") {
		ctr.reads++
		if ctr.reads > 1 {
			ctr.Output["osd pool ls detail --format json"] = strings.ReplaceAll(ctr.Output["osd pool ls detail --format json"], `"pool_id":7`, `"pool_id":9`)
		}
	}
	return ctr.poolFixtureContainer.Exec(ctx, args, opts...)
}

func TestPoolPolicyRefusesRecreatedPoolBetweenCommands(t *testing.T) {
	ctr := &replacedPoolFixture{poolFixtureContainer: policyFixture("2", "1", "1")}
	if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetQuota(t.Context(), PoolQuota{}); err == nil || len(policyMutations(ctr.poolFixtureContainer)) != 0 {
		t.Fatal("replacement pool policy changed")
	}
}

func TestPoolPolicyRefusesFixedChoiceAndChangedNativePlacement(t *testing.T) {
	for _, num := range []string{`,"num":2`, `,"num":-1`, ``} {
		ctr := policyFixture("2", "1", "1")
		ctr.Output["osd crush rule dump --format json"] = strings.ReplaceAll(ctr.Output["osd crush rule dump --format json"], `,"num":0`, num)
		if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetReplication(t.Context(), 3, 2); err == nil || len(policyMutations(ctr)) != 0 {
			t.Fatal("unsupported fixed/missing CRUSH choice mutated policy")
		}
	}
	for _, nativeEdit := range []string{`{"id":2,"weight":0}`, `{"id":8,"weight":1}`} {
		ctr := policyFixture("2", "1", "1")
		ctr.Output["osd crush dump --format json"] = strings.ReplaceAll(ctr.Output["osd crush dump --format json"], `{"id":2,"weight":1}`, nativeEdit)
		if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetReplication(t.Context(), 3, 2); err == nil || len(policyMutations(ctr)) != 0 {
			t.Fatal("cached placement hid native weight/move change")
		}
	}
}
