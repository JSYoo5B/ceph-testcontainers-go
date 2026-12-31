package cephfs_test

import (
	"context"
	"testing"
	"time"
)

func TestCephFSRemovalDispatchRequiresFreshCompleteIdlePolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states map[string]string
		accept bool
	}{
		{"no admission list", nil, false},
		{"missing target", map[string]string{"/other": "mapped"}, false},
		{"unobserved sibling state", map[string]string{"/new": "mapped", "/other": ""}, false},
		{"in-flight assignment", map[string]string{"/new": "mapped", "/other": "unmapping"}, false},
		{"previous path still listed", map[string]string{"/new": "mapped", "/old": "mapped"}, false},
		{"prior release complete", map[string]string{"/new": "mapped", "/other": "stalled"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkCephFSRemovalDispatch(tc.states, []string{"/old"}, "/new"); (err == nil) != tc.accept {
				t.Fatalf("accepted=%t, error=%v", tc.accept, err)
			}
		})
	}
}

func TestCephFSHeldReceiptRequiresNativeNonexistence(t *testing.T) {
	for _, tc := range []struct {
		code           int
		err            error
		present, valid bool
	}{
		{0, nil, true, true}, {1, nil, false, true}, {2, nil, false, false}, {1, context.Canceled, false, false},
	} {
		present, err := cephFSReceiptFilePresent(tc.code, tc.err)
		if present != tc.present || (err == nil) != tc.valid {
			t.Fatalf("code %d error %v: present %t, error %v", tc.code, tc.err, present, err)
		}
	}
}

func TestCephFSShortWindowRejectsTheOrdinaryReconnectTimeout(t *testing.T) {
	for _, tc := range []struct {
		held  time.Duration
		match bool
	}{{10 * time.Second, true}, {0, false}, {44 * time.Second, false}, {45 * time.Second, false}} {
		if cephFSShortReconnectWindow(tc.held, 10*time.Second, 45*time.Second) != tc.match {
			t.Fatal(tc)
		}
	}
}
