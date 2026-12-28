//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestStretchSplitDelivery(t *testing.T) {
	a := stretchEndpoint{"a", "mon.a", netip.MustParseAddr("192.0.2.1")}
	b := stretchEndpoint{"b", "mon.b", netip.MustParseAddr("192.0.2.2")}
	c := stretchEndpoint{"c", "mon.c", netip.MustParseAddr("192.0.2.3")}
	local := stretchEndpoint{"a", "client", netip.MustParseAddr("192.0.2.4")}
	plane := stretchPlane{plane: ceph.PublicNetworkPlane, members: []stretchEndpoint{a, b, c, local}}
	full := []int{0, 1, 2, 3, 4}
	for _, tc := range []struct {
		name                    string
		cutB                    bool
		fromB, fromC, fromLocal []int
		valid                   bool
	}{
		{"one-way", false, full, full, full, true},
		{"reciprocal", true, nil, full, full, true},
		{"reverse path also cut", false, nil, full, full, false},
		{"one-way called reciprocal", true, full, full, full, false},
		{"partial bypass", true, []int{2}, full, full, false},
		{"lost tiebreaker", true, nil, nil, full, false},
		{"missing local control", true, nil, full, nil, false},
		{"duplicate masks loss", true, nil, []int{0, 1, 2, 3, 3}, full, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[string][]int{c.addr.String(): tc.fromC, local.addr.String(): tc.fromLocal}
			if tc.fromB != nil {
				seen[b.addr.String()] = tc.fromB
			}
			if err := plane.verify(a, seen, true, tc.cutB); (err == nil) != tc.valid {
				t.Fatalf("valid=%t, got %v", tc.valid, err)
			}
		})
	}
}
