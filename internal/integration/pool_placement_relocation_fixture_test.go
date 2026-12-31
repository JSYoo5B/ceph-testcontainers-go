package integration_test

import (
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestRelocationRecoveryHold(t *testing.T) {
	pg := func(state string, degraded int64) ceph.PGState {
		return ceph.PGState{State: state, Stats: ceph.PGStats{ObjectsDegraded: degraded}}
	}
	for _, tc := range []struct {
		name    string
		samples []ceph.PGState // one PG, a sample every 5 seconds
		held    bool
	}{
		{"waiting", []ceph.PGState{pg("active+recovery_wait+degraded", 3), pg("active+recovery_wait+degraded", 3), pg("active+recovery_wait+degraded", 3), pg("active+recovery_wait+degraded", 3)}, true},
		{"reserved", []ceph.PGState{pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3)}, true},
		{"progressing", []ceph.PGState{pg("active+recovering+degraded", 4), pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 2), pg("active+recovering+degraded", 1)}, false},
		{"finished", []ceph.PGState{pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3), pg("active+clean", 0)}, false},
		{"interrupted", []ceph.PGState{pg("active+recovering+degraded", 3), pg("active+clean", 0), pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3)}, false},
		{"nothing missing", []ceph.PGState{pg("active+recovering", 0), pg("active+recovering", 0), pg("active+recovering", 0), pg("active+recovering", 0)}, false},
		{"peering", []ceph.PGState{pg("peering", 3), pg("peering", 3), pg("peering", 3), pg("peering", 3)}, false},
		{"too short", []ceph.PGState{pg("active+recovering+degraded", 3), pg("active+recovering+degraded", 3)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hold recoveryHold
			held, start := false, time.Now()
			for i, sample := range tc.samples {
				held = hold.observe(start.Add(time.Duration(i)*5*time.Second), heldObjects([]ceph.PGState{sample}))
			}
			if held != tc.held {
				t.Fatalf("held = %t, want %t", held, tc.held)
			}
		})
	}
}
