//go:build all || integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

func testStretchModeSiteOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	zones := harness.RegionalZoneConfig(t).WithZones("a", "b", "c").WithQuorumZone("c").WithMonitorZones(
		ceph.DaemonZone{Name: "a", Zone: "a"}, ceph.DaemonZone{Name: "b", Zone: "b"}).WithStretchMode("c")
	cluster := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(zones),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
			ceph.OSDConfig{Zone: "a", Host: "a-0"}, ceph.OSDConfig{Zone: "a", Host: "a-1"},
			ceph.OSDConfig{Zone: "b", Host: "b-0"}, ceph.OSDConfig{Zone: "b", Host: "b-1"}).WithPools(ceph.PoolConfig{Name: "initial", Application: "rados"})),
		ceph.WithStartupTimeout(5*time.Minute))
	obs := harness.ObserveCluster(cluster)
	checkStretchState(t, ctx, obs, false, false)
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "objects", Application: "rados"})
	if err != nil {
		t.Fatal(err)
	}
	if err := obs.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := obs.Pools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rule := checkStretchPoolState(t, ctx, pool, 2)
	seen := map[string]bool{}
	for _, p := range before {
		if checkStretchPoolState(t, ctx, p, 2) != rule {
			t.Fatalf("%s uses a different CRUSH rule", p.Name)
		}
		seen[p.Name] = true
	}
	if pool.CRUSHRule != "tc-stretch" || !seen[".mgr"] || !seen["initial"] || !seen[pool.Name] {
		t.Fatalf("unexpected pools %v or rule %s", seen, pool.CRUSHRule)
	}
	for _, p := range []ceph.PoolConfig{{Replicas: 3}, {MinSize: 1}, {FailureDomain: "zone"}, {DeviceClass: "ssd"}, {CRUSHRoot: "other"}, {ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1}}} {
		p.Name = "conflict"
		if _, err := cluster.CreatePool(ctx, p); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "stretch mode") {
			t.Fatalf("conflict %+v: %v", p, err)
		}
	}
	after, err := obs.Pools(ctx)
	if err != nil || len(after) != len(before) {
		t.Fatalf("pools after refusals: %v %v", after, err)
	}
	for _, p := range after {
		if !seen[p.Name] {
			t.Fatalf("unexpected pool %s", p.Name)
		}
	}
	a, b := harness.RegionalClient(t, ctx, cluster, "a"), harness.RegionalClient(t, ctx, cluster, "b")
	for _, site := range []struct {
		zone               string
		lose               func(context.Context, *ceph.Container, string) (*fault.ZoneLease, error)
		survivor, restored testcontainers.Container
	}{{"a", fault.IsolateZone, b, a}, {"b", fault.CrashZone, a, b}} {
		before, during := "before-"+site.zone, "during-"+site.zone
		put := func(name string) {
			harness.ExecOutput(t, ctx, site.survivor, "sh", "-ec", `printf '%s' "$1" | rados -p objects put "$1" -`, "sh", name)
		}
		put(before)
		lease, err := site.lose(ctx, cluster, site.zone)
		if err != nil {
			t.Fatal(err)
		}
		if err := obs.WaitForStretchDegraded(ctx); err != nil {
			t.Fatal(err)
		}
		checkStretchState(t, ctx, obs, true, false)
		checkStretchPoolState(t, ctx, pool, 1)
		put(during)
		if err := lease.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		checkStretchState(t, ctx, obs, true, true)
		checkStretchPoolState(t, ctx, pool, 1)
		if err := obs.WaitForStretchHealthy(ctx); err != nil {
			t.Fatal(err)
		}
		checkStretchState(t, ctx, obs, false, false)
		checkStretchPoolState(t, ctx, pool, 2)
		if err := obs.WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{before, during} {
			got := harness.MultiClusterExecOutput(t, ctx, site.restored, "rados", "-p", pool.Name, "get", name, "-")
			if string(got) != name {
				t.Fatalf("restored %s read %q for %q", site.zone, got, name)
			}
		}
		t.Logf("site %s restored, both objects match", site.zone)
	}
}

func checkStretchState(t *testing.T, parent context.Context, o *ceph.Observer, degraded, recovering bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	defer cancel()
	want := ceph.StretchModeStatus{Enabled: true, Tiebreaker: "c", Degraded: degraded, Recovering: recovering}
	for {
		got, err := o.StretchModeStatus(ctx)
		if err == nil && got == want {
			t.Logf("stretch %+v", got)
			return
		}
		if !recovering || ctx.Err() != nil || (err == nil && !got.Degraded) {
			t.Fatalf("want %+v, got %+v: %v", want, got, err)
		}
		time.Sleep(time.Second)
	}
}

func checkStretchPoolState(t *testing.T, ctx context.Context, p *ceph.Pool, minSize int) int {
	t.Helper()
	state, err := p.Status(ctx)
	if err != nil || state.Size != 4 || state.MinSize != minSize {
		t.Fatalf("pool %s want 4/%d, got %+v: %v", p.Name, minSize, state, err)
	}
	t.Logf("%s rule %d size %d/%d", p.Name, state.CRUSHRuleID, state.Size, state.MinSize)
	return state.CRUSHRuleID
}
