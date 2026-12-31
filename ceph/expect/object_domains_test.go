package expect

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func domainChildren(ids ...int) []ceph.CRUSHChild {
	children := make([]ceph.CRUSHChild, len(ids))
	for i, id := range ids {
		children[i] = ceph.CRUSHChild{ID: id, Weight: 1}
	}
	return children
}

// domainHierarchy has the hosts h1={0,1}, h2={2} and h3={3,5} below the root
// default, with class shadows for the fast OSDs 0 to 3. osd.5 is slow, osd.4
// is below another root and osd.6 is detached.
func domainHierarchy() ceph.CRUSHHierarchy {
	h := ceph.CRUSHHierarchy{FSID: healthFSID, Epoch: 40, Buckets: []ceph.CRUSHBucket{
		{ID: -1, Name: "default", Type: "root", Children: domainChildren(-2, -3, -4)},
		{ID: -2, Name: "h1", Type: "host", Children: domainChildren(0, 1)},
		{ID: -3, Name: "h2", Type: "host", Children: domainChildren(2)},
		{ID: -4, Name: "h3", Type: "host", Children: domainChildren(3, 5)},
		{ID: -11, Name: "default~fast", Type: "root", Class: "fast", Children: domainChildren(-12, -13, -14)},
		{ID: -12, Name: "h1~fast", Type: "host", Class: "fast", Children: domainChildren(0, 1)},
		{ID: -13, Name: "h2~fast", Type: "host", Class: "fast", Children: domainChildren(2)},
		{ID: -14, Name: "h3~fast", Type: "host", Class: "fast", Children: domainChildren(3)},
		{ID: -21, Name: "spare", Type: "root", Children: domainChildren(-22)},
		{ID: -22, Name: "h9", Type: "host", Children: domainChildren(4)},
	}, Pools: []ceph.CRUSHPool{{ID: 5, Name: "orders", RuleID: 1, RuleName: "by-host", Placement: &ceph.PoolPlacement{CRUSHRoot: "default", FailureDomain: "host"}}}}
	for id := range 7 {
		class := "fast"
		if id >= 4 {
			class = "slow"
		}
		h.Devices = append(h.Devices, ceph.CRUSHDevice{ID: id, Name: fmt.Sprintf("osd.%d", id), Class: class, UUID: healthOther, Reweight: 1})
	}
	return h
}

func domainObject(up, acting []int) ceph.ObjectPlacement {
	return ceph.ObjectPlacement{FSID: healthFSID, PoolID: 5, PoolName: "orders", Namespace: "a", Object: "b/c", OSDMapEpoch: 40, PGID: "5.1", Up: up, Acting: acting, UpPrimary: -1, ActingPrimary: -1}
}

func domainWant(replicas ObjectReplicas) ObjectDomains {
	return ObjectDomains{FSID: healthFSID, Pool: ceph.PoolState{ID: 5, Name: "orders"}, Namespace: "a", Object: "b/c", Replicas: replicas, Size: 3,
		Placement: ceph.PoolPlacement{CRUSHRoot: "default", FailureDomain: "host"}}
}

func TestObjectDomainVerdicts(t *testing.T) {
	spread := []int{0, 2, 3}
	fast := func(e *ObjectDomains, _ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
		e.Placement.DeviceClass, h.Pools[0].Placement.DeviceClass = "fast", "fast"
	}
	type edit = func(*ObjectDomains, *ceph.ObjectPlacement, *ceph.CRUSHHierarchy)
	for _, tc := range []struct {
		name       string
		up, acting []int
		replicas   ObjectReplicas
		edit       edit
		reasons    string
	}{
		{"up spans the hosts", spread, []int{0, 1, 2}, ObjectReplicasUp, nil, "[]"},
		{"acting shares a host", spread, []int{0, 1, 2}, ObjectReplicasActing, nil, "[host h1 (-2) shared-domain: want one replica, observed osds [0 1]]"},
		{"class branch spans the hosts", spread, spread, ObjectReplicasUp, fast, "[]"},
		{"class branch shares a host", []int{2, 1, 0}, spread, ObjectReplicasUp, fast, "[host h1~fast (-12) shared-domain: want one replica, observed osds [0 1]]"},
		{"osd domain", []int{0, 1, 2}, spread, ObjectReplicasUp, func(e *ObjectDomains, _ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			e.Placement.FailureDomain, h.Pools[0].Placement.FailureDomain = "osd", "osd"
		}, "[]"},
		{"missing slot", []int{0, pgNone, 3}, spread, ObjectReplicasUp, nil, "[size: want 3, observed 2 in [0 2147483647 3]]"},
		{"empty set", []int{}, spread, ObjectReplicasUp, nil, "[size: want 3, observed 0 in []]"},
		{"unrelated branch", []int{0, 2, 4}, spread, ObjectReplicasUp, nil, "[osd.4 off-branch: want below root default, observed elsewhere]"},
		{"detached leaf", []int{0, 2, 6}, spread, ObjectReplicasUp, nil, "[osd.6 off-branch: want below root default, observed elsewhere]"},
		{"wrong class", []int{0, 2, 5}, spread, ObjectReplicasUp, fast, "[osd.5 device-class: want fast, observed slow]"},
		{"no host above the OSD", []int{0, 2, 4}, spread, ObjectReplicasUp, func(_ *ObjectDomains, _ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			h.Buckets[0].Children = append(h.Buckets[0].Children, ceph.CRUSHChild{ID: 4})
		}, "[osd.4 no-domain: want in a host, observed none]"},
		{"two paths through one host", spread, spread, ObjectReplicasUp, func(_ *ObjectDomains, _ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			h.Buckets = append(h.Buckets, ceph.CRUSHBucket{ID: -30, Name: "r1", Type: "rack", Children: domainChildren(-3)})
			h.Buckets[0].Children = append(h.Buckets[0].Children, ceph.CRUSHChild{ID: -30})
		}, "[]"},
		{"changed rule", spread, spread, ObjectReplicasUp, func(_ *ObjectDomains, _ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			h.Pools[0].Placement.FailureDomain = "osd"
		}, "[rule: want root=default domain=host, observed root=default domain=osd]"},
		{"requested root absent", spread, spread, ObjectReplicasUp, func(e *ObjectDomains, _ *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) {
			e.Placement.CRUSHRoot = "spare2"
		}, "[rule: want root=spare2 domain=host, observed root=default domain=host osd.0 off-branch: want below root spare2, observed elsewhere" +
			" osd.2 off-branch: want below root spare2, observed elsewhere osd.3 off-branch: want below root spare2, observed elsewhere]"},
		{"same-name pool", spread, spread, ObjectReplicasUp, func(_ *ObjectDomains, o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) {
			o.PoolID, o.PGID, o.OSDMapEpoch = 6, "6.1", 41
		}, "[pool: want orders/5, observed orders/6]"},
		{"same rendered name", spread, spread, ObjectReplicasUp, func(_ *ObjectDomains, o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) {
			o.Namespace, o.Object = "a/b", "c"
		}, `[object: want "b/c" in namespace "a", observed "c" in namespace "a/b"]`},
		{"other cluster", spread, spread, ObjectReplicasUp, func(e *ObjectDomains, _ *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) { e.FSID = healthOther },
			"[fsid: want " + healthOther + ", observed " + healthFSID + "]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, object, h := domainWant(tc.replicas), domainObject(tc.up, tc.acting), domainHierarchy()
			if tc.edit != nil {
				tc.edit(&e, &object, &h)
			}
			got, err := e.Evaluate(object, h)
			if err != nil || fmt.Sprint(got.Mismatches) != tc.reasons || got.Matched != (tc.reasons == "[]") {
				t.Fatalf("matched=%t %v\nwant %s, err=%v", got.Matched, got.Mismatches, tc.reasons, err)
			}
			slices.Reverse(h.Buckets)
			for i := range h.Buckets {
				slices.Reverse(h.Buckets[i].Children)
			}
			if again, err := e.Evaluate(object, h); err != nil || !slices.Equal(again.Mismatches, got.Mismatches) {
				t.Fatalf("bucket order changed the result: %v %v", again, err)
			}
		})
	}
}

func TestObjectDomainsGiveNoVerdictWithoutAnAttribution(t *testing.T) {
	for name, tc := range map[string]struct {
		edit    func(*ceph.ObjectPlacement, *ceph.CRUSHHierarchy)
		changed bool
	}{
		// The acting set shares a host, which skewed epochs must not report.
		"epoch skew":    {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Epoch++ }, true},
		"two clusters":  {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.FSID = healthOther }, false},
		"no buckets":    {func(o *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { o.Acting, h.Buckets = []int{0, 2, 3}, nil }, false},
		"no class root": {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Pools[0].Placement.DeviceClass = "slow" }, false},
		"self-edge": {func(o *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			o.Acting, h.Buckets[0].Children = []int{0, 2, 3}, append(h.Buckets[0].Children, ceph.CRUSHChild{ID: -1})
		}, false},
		"cycle off the branch": {func(o *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			o.Acting, h.Buckets[9].Children = []int{0, 2, 3}, append(h.Buckets[9].Children, ceph.CRUSHChild{ID: -21})
		}, false},
		"no hierarchy":       {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { *h = ceph.CRUSHHierarchy{} }, false},
		"unlisted pool":      {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Pools = nil }, false},
		"renamed pool":       {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Pools[0].Name = "x" }, false},
		"uninterpreted rule": {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Pools[0].Placement = nil }, false},
		"unlisted OSD":       {func(o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) { o.Acting = []int{0, 2, 9} }, false},
		"repeated OSD":       {func(o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) { o.Acting = []int{0, 0, 2} }, false},
		"no acting set":      {func(o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) { o.Acting = nil }, false},
		"foreign PG":         {func(o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) { o.PGID = "50.1" }, false},
		"no epoch":           {func(o *ceph.ObjectPlacement, _ *ceph.CRUSHHierarchy) { o.OSDMapEpoch = 0 }, false},
		"unknown child":      {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Buckets[1].Children[0].ID = 77 }, false},
		"repeated bucket":    {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Buckets[1].ID = -3 }, false},
		"repeated root":      {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) { h.Buckets[8].Name = "default" }, false},
		"two hosts above": {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			h.Buckets[2].Children = append(h.Buckets[2].Children, ceph.CRUSHChild{ID: 0})
		}, false},
		"nested hosts": {func(_ *ceph.ObjectPlacement, h *ceph.CRUSHHierarchy) {
			h.Buckets[0].Children = h.Buckets[0].Children[:2]
			h.Buckets[1].Children = append(h.Buckets[1].Children, ceph.CRUSHChild{ID: -3})
			h.Buckets[0].Children = h.Buckets[0].Children[:1]
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			object, h := domainObject([]int{0, 2, 3}, []int{0, 1, 2}), domainHierarchy()
			tc.edit(&object, &h)
			got, err := domainWant(ObjectReplicasActing).Evaluate(object, h)
			if err == nil || got.Matched || len(got.Mismatches) != 0 || errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrSampleChanged) != tc.changed {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
	for name, damage := range map[string]func(*ObjectDomains){
		"fsid":     func(e *ObjectDomains) { e.FSID = "x" },
		"pool":     func(e *ObjectDomains) { e.Pool.ID = 0 },
		"object":   func(e *ObjectDomains) { e.Object = "" },
		"replicas": func(e *ObjectDomains) { e.Replicas = "" },
		"size":     func(e *ObjectDomains) { e.Size = 0 },
		"root":     func(e *ObjectDomains) { e.Placement.CRUSHRoot = "" },
		"domain":   func(e *ObjectDomains) { e.Placement.FailureDomain = "root" },
	} {
		t.Run("expectation "+name, func(t *testing.T) {
			e := domainWant(ObjectReplicasUp)
			damage(&e)
			if got, err := e.Evaluate(domainObject([]int{0, 2, 3}, []int{0, 2, 3}), domainHierarchy()); !errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}

func TestObjectDomainsKeepNoAliasOfCallerData(t *testing.T) {
	object, h := domainObject([]int{0, 2, 3}, []int{0, 2, 3}), domainHierarchy()
	got, err := domainWant(ObjectReplicasUp).Evaluate(object, h)
	if err != nil || !got.Matched {
		t.Fatal(got, err)
	}
	object.Up[0], h.Buckets[0].Children[0].ID, h.Pools[0].Placement.FailureDomain, h.Devices[0].Class = 9, 9, "x", "x"
	if got.Object.Up[0] != 0 || got.Hierarchy.Buckets[0].Children[0].ID != -2 || got.Hierarchy.Pools[0].Placement.FailureDomain != "host" || got.Hierarchy.Devices[0].Class != "fast" {
		t.Fatalf("the result shares caller data: %+v", got)
	}
}
