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

const stretchReplacementDump = `{"epoch":10,"mons":[
	{"name":"c","crush_location":"{zone=c}"},
	{"name":"b","crush_location":"{zone=b}"},
	{"name":"d","crush_location":[{"key":"zone","val":"a"}]}]}`

func TestStretchReplacementQuorum(t *testing.T) {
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
				err := waitStretchReplacement(t, ctx, read, func() []byte {
					ready = true
					return []byte(stretchReplacementDump)
				})
				if tc.converges {
					if err != nil || !ready {
						t.Fatalf("want full quorum across readiness, got ready=%t err=%v", ready, err)
					}
				} else if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("want convergence deadline, got %v", err)
				}
			})
		})
	}
}

func TestStretchLocations(t *testing.T) {
	const dump = stretchReplacementDump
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
