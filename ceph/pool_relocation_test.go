package ceph

import (
	"slices"
	"strings"
	"testing"
)

const relocationRules = `[{"rule_id":3,"rule_name":"tc-fixture-replicated","steps":[{"op":"take","item_name":"default"},{"op":"chooseleaf_firstn","type":"osd","num":0},{"op":"emit"}]}]`

func relocationFixture() *poolFixtureContainer {
	ctr := policyFixture("2", "1", "1")
	ctr.Output["osd crush rule dump --format json"] = relocationRules
	return ctr
}

func relocationMutations(ctr *poolFixtureContainer) []string {
	var result []string
	for _, args := range ctr.Calls {
		if slices.Contains(args, "set") || slices.Contains(args, "create-replicated") {
			result = append(result, strings.Join(args, " "))
		}
	}
	return result
}

func TestPoolPlacementCreatesHashedRuleAndSelectsIt(t *testing.T) {
	ctr := relocationFixture()
	rule := poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "osd", DeviceClass: "ssd"})
	if !strings.HasPrefix(rule, "tc-fixture-placement-") || len(rule) != len("tc-fixture-placement-")+8 {
		t.Fatalf("unexpected placement rule name %q", rule)
	}
	if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetPlacement(t.Context(), PoolPlacement{DeviceClass: "ssd"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"osd crush rule create-replicated " + rule + " default osd ssd", "osd pool set fixture crush_rule " + rule}
	if !slices.Equal(relocationMutations(ctr), want) {
		t.Fatalf("unexpected placement commands: %v", relocationMutations(ctr))
	}
}

func TestPoolPlacementReusesMatchingFixtureRules(t *testing.T) {
	ctr := relocationFixture()
	rule := poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "osd", DeviceClass: "ssd"})
	ctr.Output["osd crush rule dump --format json"] = strings.TrimSuffix(relocationRules, "]") +
		`,{"rule_id":4,"rule_name":"` + rule + `","steps":[{"op":"take","item_name":"default~ssd"},{"op":"choose_firstn","type":"osd","num":0},{"op":"emit"}]}]`
	ctr.Output["osd pool ls detail --format json"] = strings.Replace(ctr.Output["osd pool ls detail --format json"], `"crush_rule":3`, `"crush_rule":4`, 1)
	if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetPlacement(t.Context(), PoolPlacement{}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"osd pool set fixture crush_rule tc-fixture-replicated"}; !slices.Equal(relocationMutations(ctr), want) {
		t.Fatalf("original rule was not reused: %v", relocationMutations(ctr))
	}
	// The current rule already matches, so moving to it again is a no-op.
	if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetPlacement(t.Context(), PoolPlacement{DeviceClass: "ssd"}); err != nil || len(relocationMutations(ctr)) != 1 {
		t.Fatalf("matching placement mutated the pool: %v %v", relocationMutations(ctr), err)
	}
}

func TestPoolPlacementRefusesUnsafeRequestsBeforeMutation(t *testing.T) {
	for name, prepare := range map[string]func(*poolFixtureContainer) PoolPlacement{
		"invalid domain": func(*poolFixtureContainer) PoolPlacement { return PoolPlacement{FailureDomain: "datacenter"} },
		"erasure pool": func(ctr *poolFixtureContainer) PoolPlacement {
			ctr.Output["osd pool ls detail --format json"] = strings.Replace(ctr.Output["osd pool ls detail --format json"], `"type":1`, `"type":3`, 1)
			return PoolPlacement{DeviceClass: "ssd"}
		},
		"insufficient class domains": func(*poolFixtureContainer) PoolPlacement { return PoolPlacement{DeviceClass: "hdd"} },
		"conflicting hashed rule": func(ctr *poolFixtureContainer) PoolPlacement {
			rule := poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "osd", DeviceClass: "ssd"})
			ctr.Output["osd crush rule dump --format json"] = strings.TrimSuffix(relocationRules, "]") +
				`,{"rule_id":4,"rule_name":"` + rule + `","steps":[{"op":"take","item_name":"default"},{"op":"chooseleaf_firstn","type":"host","num":0},{"op":"emit"}]}]`
			return PoolPlacement{DeviceClass: "ssd"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctr := relocationFixture()
			placement := prepare(ctr)
			if err := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 3), "fixture").SetPlacement(t.Context(), placement); err == nil || len(relocationMutations(ctr)) != 0 {
				t.Fatalf("unsafe placement mutated Ceph: %v %v", relocationMutations(ctr), err)
			}
		})
	}
	replaced := &replacedPoolFixture{poolFixtureContainer: relocationFixture()}
	replaced.Output["osd crush rule dump --format json"] = relocationRules
	if err := poolHandle(t, t.Context(), poolFixtureCluster(replaced, 3), "fixture").SetPlacement(t.Context(), PoolPlacement{DeviceClass: "ssd"}); err == nil || slices.ContainsFunc(relocationMutations(replaced.poolFixtureContainer), func(c string) bool { return strings.Contains(c, "crush_rule") }) {
		t.Fatal("replacement pool received the placement rule")
	}
}

func TestPoolPlacementDefaultsToTheClusterCRUSHRoot(t *testing.T) {
	for root, want := range map[string]string{"": "default", "rack-root": "rack-root"} {
		config, err := normalizePoolPlacement(PoolPlacement{}, clusterCRUSHRoot(options{defaultCRUSHRoot: root}))
		if err != nil || config.CRUSHRoot != want {
			t.Fatalf("cluster root %q: placement root %q, want %q: %v", root, config.CRUSHRoot, want, err)
		}
	}
	config, err := normalizePoolPlacement(PoolPlacement{CRUSHRoot: "other"}, "rack-root")
	if err != nil || config.CRUSHRoot != "other" {
		t.Fatalf("an explicit root was replaced: %q %v", config.CRUSHRoot, err)
	}
}

func TestSetPlacementReusesExistingZoneRuleAfterLostReply(t *testing.T) {
	ctr := relocationFixture()
	name := poolPlacementRuleName("fixture", PoolPlacement{CRUSHRoot: "default", FailureDomain: "zone"})
	ctr.Output["osd crush rule dump --format json"] = strings.TrimSuffix(relocationRules, "]") +
		`,{"rule_id":4,"rule_name":"` + name + `","steps":[{"op":"take","item_name":"default"},{"op":"chooseleaf_firstn","type":"zone","num":0},{"op":"emit"}]}]`
	ctr.Output["osd crush dump --format json"] = `{"devices":[{"id":0},{"id":1}],"buckets":[
		{"id":-1,"name":"default","type_name":"root","items":[{"id":-2,"weight":1},{"id":-3,"weight":1}]},
		{"id":-2,"name":"a","type_name":"zone","items":[{"id":0,"weight":1}]},
		{"id":-3,"name":"b","type_name":"zone","items":[{"id":1,"weight":1}]}]}`
	pool := poolHandle(t, t.Context(), poolFixtureCluster(ctr, 2), "fixture")
	placement := PoolPlacement{FailureDomain: "zone"}
	if err := pool.SetPlacement(t.Context(), placement); err != nil {
		t.Fatal(err)
	}
	ctr.Output["osd pool ls detail --format json"] = strings.Replace(ctr.Output["osd pool ls detail --format json"], `"crush_rule":3`, `"crush_rule":4`, 1)
	if err := pool.SetPlacement(t.Context(), placement); err != nil {
		t.Fatal(err)
	}
	if err := pool.SetReplication(t.Context(), 2, 2); err != nil {
		t.Fatal(err)
	}
	if got := relocationMutations(ctr); !slices.Equal(got, []string{"osd pool set fixture crush_rule " + name, "osd pool set fixture min_size 2"}) {
		t.Fatalf("unexpected zone placement mutations: %v", got)
	}
}
