package ceph

import (
	"slices"
	"testing"
)

func TestManagerPoolCompatibilityRespectsExplicitConfig(t *testing.T) {
	for _, tc := range []struct {
		config  string
		disable bool
	}{
		{"", true},
		{"[global]\nmgr pool = true", false},
		{"[mgr]\nmgr_pool = false", false},
		{"[mgr.a]\nmgr_pool = true", false},
		{"[mgr.b]\nmgr_pool = true", true},
		{"[osd]\nmgr_pool = true", true},
	} {
		var o options
		if tc.config != "" {
			if err := o.applyUserConfig([]byte(tc.config)); err != nil {
				t.Fatal(err)
			}
		}
		var want []string
		if tc.disable && disableManagerPool {
			want = []string{"--mgr-pool=false"}
		}
		if got := o.managerPoolArgs("a"); !slices.Equal(got, want) {
			t.Errorf("config %q: got %v, want %v", tc.config, got, want)
		}
	}
}
