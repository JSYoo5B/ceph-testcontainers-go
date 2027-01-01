package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

const stretchMonitorDump = `{"epoch":10,"mons":[
	{"name":"c","crush_location":"{zone=c}"},
	{"name":"b","crush_location":"{zone=b}"},
	{"name":"d","crush_location":[{"key":"zone","val":"a"}]}]}`

func TestStretchQuorumConvergence(t *testing.T) {
	var base ceph.QuorumStatus
	if err := json.Unmarshal([]byte(`{"monmap":{"fsid":"00000000-0000-4000-8000-000000000001","mons":[{"name":"b"},{"name":"c"},{"name":"d"}]}}`), &base); err != nil {
		t.Fatal(err)
	}
	base.MonMapEpoch = 10
	base.Leader = "d"
	sample := func(election uint64, names string) ceph.QuorumStatus {
		q := base
		q.ElectionEpoch = election
		q.QuorumNames = strings.Split(names, "")
		return q
	}
	partial := sample(56, "cd")
	full := sample(58, "bcd")
	changed := full
	changed.MonMapEpoch--
	extra := full
	extra.MonMap.Mons = append(extra.MonMap.Mons, extra.MonMap.Mons[0])
	extra.MonMap.Mons[3].Name = "a"

	for _, tc := range []struct {
		name      string
		samples   []ceph.QuorumStatus
		converges bool
	}{
		{"still electing after a removal", []ceph.QuorumStatus{sample(46, "bd"), sample(48, "bcd")}, true},
		{"rejoins after partial quorum", []ceph.QuorumStatus{partial, full, sample(58, "dcb")}, true},
		{"recovers after losing b during readiness", []ceph.QuorumStatus{sample(54, "bcd"), partial, full, full}, true},
		{"missing after readiness", []ceph.QuorumStatus{sample(54, "bcd"), partial}, false},
		{"different elections around readiness", []ceph.QuorumStatus{full, sample(60, "bcd"), partial}, false},
		{"different maps around readiness", []ceph.QuorumStatus{changed, full, partial}, false},
		{"stale locations", []ceph.QuorumStatus{changed}, false},
		{"extra monmap member", []ceph.QuorumStatus{extra}, false},
		{"persistent majority", []ceph.QuorumStatus{partial}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				remaining := tc.samples
				read := func(context.Context) (ceph.QuorumStatus, error) {
					q := remaining[0]
					if len(remaining) > 1 {
						remaining = remaining[1:]
					}
					return q, nil
				}
				ready := false
				epoch, err := waitStretchQuorum(t, ctx, tc.name, []string{"b", "c", "d"}, read, func() []byte {
					ready = true
					return []byte(stretchMonitorDump)
				})
				if tc.converges {
					if err != nil || !ready || epoch != 10 {
						t.Fatalf("want full quorum across readiness at monmap 10, got ready=%t monmap=%d err=%v", ready, epoch, err)
					}
				} else if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("want convergence deadline, got %v", err)
				}
			})
		})
	}
}

func TestStretchLocations(t *testing.T) {
	const dump = stretchMonitorDump
	names := []string{"b", "c", "d"}
	if err := stretchLocations([]byte(dump), 10, names); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(dump, "10", "9", 1),
		strings.Replace(dump, "zone=b", "zone=a", 1),
		strings.ReplaceAll(dump, "b", "c"),
		strings.Replace(dump, `"val":"a"`, `"val":"b"`, 1),
	} {
		if err := stretchLocations([]byte(bad), 10, names); err == nil {
			t.Errorf("accepted inconsistent monmap %s", bad)
		}
	}
}

func TestStretchZoneWeights(t *testing.T) {
	h := ceph.CRUSHHierarchy{Buckets: []ceph.CRUSHBucket{
		{ID: -1, Name: "default", Type: "root", Children: []ceph.CRUSHChild{{ID: -6, Weight: 129}, {ID: -3, Weight: 193}}},
		{ID: -3, Name: "a", Type: "zone", Weight: 193},
		{ID: -6, Name: "b", Type: "zone", Weight: 128},
		{ID: -9, Name: "a~hdd", Class: "hdd", Type: "zone", Weight: 193},
	}}
	unequal, err := stretchZoneWeights(h)
	if err != nil || unequal != (stretchWeights{193, 129}) {
		t.Fatalf("root weights = %+v, %v", unequal, err)
	}
	initial, balanced := stretchWeights{129, 129}, stretchWeights{193, 193}
	if !unequal.matchesAddition(initial, "a") || !balanced.matchesAddition(unequal, "b") {
		t.Fatal("expected site a to grow first and site b to catch up")
	}
	if initial.matchesAddition(initial, "a") || balanced.matchesAddition(initial, "a") ||
		unequal.matchesAddition(unequal, "b") || initial.matchesAddition(unequal, "b") {
		t.Fatal("accepted unchanged weights, growth at both sites or loss of the added weight")
	}
	for _, edge := range []ceph.CRUSHChild{{ID: -9, Weight: 193}, {ID: -3, Weight: 193}, {ID: -6}} {
		h.Buckets[0].Children[0] = edge
		if _, err := stretchZoneWeights(h); err == nil {
			t.Errorf("accepted invalid site b edge %+v", edge)
		}
	}
}

func TestStretchWeightWarning(t *testing.T) {
	const older, current = "UNEVEN_WEIGHTS_STRETCH_MODE", "STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE"
	queryErr := errors.New("query failed")
	for _, tc := range []struct {
		name  string
		want  bool
		reads []string
		last  string
		err   error
	}{
		{"older appears", true, []string{"", older}, "[" + older + "]", nil},
		{"current appears", true, []string{current}, "[" + current + "]", nil},
		{"both clear", false, []string{older, current, ""}, "[]", nil},
		{"unrelated check", false, []string{"OSD_DOWN"}, "[OSD_DOWN]", nil},
		{"missing warning", true, []string{""}, "[]", context.DeadlineExceeded},
		{"persistent warning", false, []string{older}, "[" + older + "]", context.DeadlineExceeded},
		{"first query fails", false, []string{"error"}, "unavailable", queryErr},
		{"last query fails", true, []string{"", "PG_DEGRADED", "error"}, "[PG_DEGRADED]", queryErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				reads := tc.reads
				last, err := waitStretchWeightWarning(ctx, func(context.Context) (ceph.HealthSnapshot, error) {
					code := reads[0]
					if len(reads) > 1 {
						reads = reads[1:]
					}
					if code == "error" {
						return ceph.HealthSnapshot{}, queryErr
					}
					h := ceph.HealthSnapshot{Checks: map[string]ceph.HealthCheck{}}
					if code != "" {
						h.Checks[code] = ceph.HealthCheck{}
					}
					return h, nil
				}, tc.want)
				if !errors.Is(err, tc.err) || last != tc.last {
					t.Fatalf("last codes=%q err=%v, want %q and %v", last, err, tc.last, tc.err)
				}
			})
		})
	}
}
