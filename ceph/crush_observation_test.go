package ceph

import (
	"errors"
	"strings"
	"testing"
)

func TestDetachedCRUSHNodesAndTakeType(t *testing.T) {
	dump := []byte(`{"epoch":3,"fsid":"cluster","flags":"","pools":[{"pool":2,"pool_name":"sample","crush_rule":1}],"osds":[{"osd":0,"uuid":"first","weight":1,"up":1,"in":1}]}`)
	tree := []byte(`{"devices":[{"id":0,"name":"osd.0"}],"buckets":[{"id":-2,"name":"spare","type_name":"host","weight":0,"items":[]},{"id":-1,"name":"default","type_name":"root","weight":0,"items":[]},{"id":-3,"name":"default~ssd","type_name":"root","weight":0,"items":[]}]}`)
	for _, take := range []string{"spare", "default", "default~ssd"} {
		n := 0
		rule := crushRule{id: 1, name: "custom", steps: []crushRuleStep{{op: "take", itemName: take}, {op: "choose_firstn", kind: "osd", num: &n}, {op: "emit"}}}
		h, err := joinHierarchy(dump, tree, dump, []crushRule{rule}, "cluster", &Container{})
		if err != nil || len(h.Buckets) != 3 || len(h.Devices) != 1 || (h.Pools[0].Placement == nil) != (take == "spare") {
			t.Fatalf("take %s: %+v %v", take, h, err)
		}
	}
}

func TestCRUSHDeviceGap(t *testing.T) {
	dump := osdPolicySnapshot{osds: map[int]OSDState{0: {UUID: "first"}, 2: {UUID: "third"}}}
	tree := `{"devices":[{"id":0,"name":"osd.0"},{"id":1,"name":"device1"},{"id":2,"name":"osd.2"}],"buckets":[{"id":-1,"name":"default","type_name":"root","weight":10,"items":[{"id":0,"weight":5},{"id":2,"weight":5}]}]}`
	var h CRUSHHierarchy
	if err := h.decodeTree([]byte(tree), dump); err != nil || len(h.Devices) != 2 || h.Devices[1].ID != 2 {
		t.Fatalf("purged slot: %+v %v", h, err)
	}
	for _, bad := range []string{strings.Replace(tree, "device1", "osd.1", 1), strings.Replace(tree, `"id":2,"weight"`, `"id":1,"weight"`, 1)} {
		if err := new(CRUSHHierarchy).decodeTree([]byte(bad), dump); err == nil {
			t.Fatal("accepted foreign device or dangling reference")
		}
	}
}

func TestCRUSHHierarchyEpochChangeIsNotADecodeFailure(t *testing.T) {
	before := []byte(`{"epoch":3,"fsid":"cluster","flags":"","pools":[],"osds":[{"osd":0,"uuid":"first","weight":1,"up":1,"in":1}]}`)
	after := []byte(strings.Replace(string(before), `"epoch":3`, `"epoch":4`, 1))
	tree := []byte(`{"devices":[{"id":0,"name":"osd.0"}],"buckets":[{"id":-1,"name":"default","type_name":"root","weight":0,"items":[]}]}`)
	if _, err := joinHierarchy(before, tree, before, nil, "cluster", &Container{}); err != nil {
		t.Fatalf("stable epoch: %v", err)
	}
	h, err := joinHierarchy(before, tree, after, nil, "cluster", &Container{})
	if !errors.Is(err, ErrSampleChanged) || err.Error() == "inconsistent native CRUSH hierarchy" || h.Epoch != 0 || h.Buckets != nil {
		t.Fatalf("epoch change: %+v %v", h, err)
	}
	// An OSD that joined before the tree was read is in the tree and in the
	// second map only.
	joined := []byte(strings.Replace(string(after), `"in":1}]`, `"in":1},{"osd":1,"uuid":"second","weight":1,"up":1,"in":1}]`, 1))
	grown := []byte(strings.Replace(string(tree), `{"id":0,"name":"osd.0"}`, `{"id":0,"name":"osd.0"},{"id":1,"name":"osd.1"}`, 1))
	if h, err := joinHierarchy(before, grown, joined, nil, "cluster", &Container{}); !errors.Is(err, ErrSampleChanged) || h.Devices != nil {
		t.Fatalf("OSD added during the read: %+v %v", h, err)
	}
	if _, err := joinHierarchy(before, grown, before, nil, "cluster", &Container{}); err == nil || errors.Is(err, ErrSampleChanged) {
		t.Fatalf("a tree with an unknown OSD in an unchanged epoch: %v", err)
	}
	if _, err := joinHierarchy(before, tree, []byte("{"), nil, "cluster", &Container{}); err == nil || errors.Is(err, ErrSampleChanged) {
		t.Fatalf("undecodable OSDMap: %v", err)
	}
}
