//go:build all || integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

func newStretchCluster(t *testing.T, network ceph.NetworkConfig) *ceph.Container {
	t.Helper()
	zones := harness.RegionalZoneConfig(t).WithZones("a", "b", "c").WithQuorumZone("c").WithMonitorZones(
		ceph.DaemonZone{Name: "a", Zone: "a"}, ceph.DaemonZone{Name: "b", Zone: "b"}, ceph.DaemonZone{Name: "d", Zone: "a"}, ceph.DaemonZone{Name: "e", Zone: "c"}).WithStretchMode("c")
	return harness.NewRegionalCluster(t, ceph.Run, ceph.WithNetworkConfig(network), ceph.WithZoneConfig(zones),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
			ceph.OSDConfig{Zone: "a", Host: "a-0"}, ceph.OSDConfig{Zone: "a", Host: "a-1"},
			ceph.OSDConfig{Zone: "b", Host: "b-0"}, ceph.OSDConfig{Zone: "b", Host: "b-1"}).WithPools(ceph.PoolConfig{Name: "initial", Application: "rados"})),
		ceph.WithStartupTimeout(5*time.Minute))
}

func testStretchModeSiteOutage(t *testing.T) {
	t.Run("selective-split", testStretchSplit)
	t.Run("whole-site", func(t *testing.T) { testStretchOutages(t, false) })
}

func testStretchModeTopologyChanges(t *testing.T) {
	testStretchOutages(t, true)
}

func testStretchOutages(t *testing.T, changes bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	cluster := newStretchCluster(t, ceph.NetworkConfig{})
	obs := harness.ObserveCluster(cluster)
	checkStretchState(t, ctx, obs, false, false)
	if changes {
		changeStretchMonitors(t, ctx, cluster, obs)
		changeStretchOSDs(t, ctx, cluster, obs)
	}
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "objects", Application: "rados"})
	if err != nil {
		t.Fatal(err)
	}
	waitStretchReady(t, ctx, obs)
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
		if changes && site.zone == "b" {
			break
		}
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
		if changes {
			names := stretchInventory(t, ctx, cluster, "osd", "pool", "ls")
			_, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "degraded"})
			requireStretchRefusal(t, err)
			if !bytes.Equal(names, stretchInventory(t, ctx, cluster, "osd", "pool", "ls")) {
				t.Fatal("degraded creation changed pools")
			}
		}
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
			got := harness.TopologyExecOutput(t, ctx, site.restored, "rados", "-p", pool.Name, "get", name, "-")
			if string(got) != name {
				t.Fatalf("restored %s read %q for %q", site.zone, got, name)
			}
		}
		t.Logf("site %s restored, both objects match", site.zone)
	}
	if changes {
		for _, p := range after {
			if p.Name == ".mgr" {
				requireStretchRefusal(t, p.Remove(ctx))
			}
		}
		if err := pool.Remove(ctx); err != nil {
			t.Fatal(err)
		}
		waitStretchReady(t, ctx, obs)
		remaining, err := obs.Pools(ctx)
		if err != nil || len(remaining) != len(after)-1 {
			t.Fatalf("remaining pools: %v %v", remaining, err)
		}
		for _, p := range remaining {
			if p.Name == pool.Name || checkStretchPoolState(t, ctx, p, 2) != rule {
				t.Fatalf("unexpected pool after removal: %s", p.Name)
			}
		}
		stretchInventory(t, ctx, cluster, "osd", "crush", "rule", "dump", "tc-stretch")
	}
}

func waitStretchReady(t *testing.T, ctx context.Context, o *ceph.Observer) {
	t.Helper()
	if err := o.WaitForStretchHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	checkStretchState(t, ctx, o, false, false)
	if err := o.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
}

func requireStretchRefusal(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "stretch mode") {
		t.Fatalf("expected stretch mode refusal, got %v", err)
	}
}

func stretchInventory(t *testing.T, ctx context.Context, c *ceph.Container, args ...string) []byte {
	t.Helper()
	data, err := c.Ceph(ctx, append(args, "--format", "json")...)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func checkStretchQuorum(t *testing.T, ctx context.Context, c *ceph.Container, o *ceph.Observer, names string) uint64 {
	t.Helper()
	q, err := o.QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(q.QuorumNames)
	if strings.Join(q.QuorumNames, "") != names || len(q.MonMap.Mons) != len(names) {
		t.Fatalf("want quorum %s, got %+v", names, q)
	}
	var dump struct {
		Mons []struct {
			Name     string
			Location any `json:"crush_location"`
		}
	}
	if err := json.Unmarshal(stretchInventory(t, ctx, c, "mon", "dump"), &dump); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a": "a", "b": "b", "c": "c", "d": "a"}
	if len(dump.Mons) != len(names) {
		t.Fatal(dump)
	}
	for _, m := range dump.Mons {
		// Older patches print the location as a string, later ones as an array.
		text, array := "{zone="+want[m.Name]+"}", []any{map[string]any{"key": "zone", "val": want[m.Name]}}
		if !slices.Contains(q.QuorumNames, m.Name) || m.Location != any(text) && !reflect.DeepEqual(m.Location, any(array)) {
			t.Fatalf("unexpected MON location %+v", m)
		}
	}
	return q.MonMapEpoch
}

func changeStretchMonitors(t *testing.T, ctx context.Context, c *ceph.Container, o *ceph.Observer) {
	t.Helper()
	epoch := checkStretchQuorum(t, ctx, c, o, "abc")
	for _, name := range []string{"unknown", "e"} {
		_, err := c.AddMonitor(ctx, name)
		requireStretchRefusal(t, err)
	}
	if checkStretchQuorum(t, ctx, c, o, "abc") != epoch {
		t.Fatal("refused additions changed monmap")
	}
	d, err := c.AddMonitor(ctx, "d")
	if err != nil {
		t.Fatal(err)
	}
	waitStretchReady(t, ctx, o)
	checkStretchQuorum(t, ctx, c, o, "abcd")
	mons, err := c.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*ceph.MonitorContainer{}
	for _, m := range mons {
		byName[m.DaemonName] = m
	}
	if err := byName["a"].Remove(ctx); err != nil {
		t.Fatal(err)
	}
	waitStretchReady(t, ctx, o)
	epoch = checkStretchQuorum(t, ctx, c, o, "bcd")
	for _, m := range []*ceph.MonitorContainer{byName["c"], d} {
		requireStretchRefusal(t, m.Remove(ctx))
		state, err := m.State(ctx)
		if err != nil || !state.Running || checkStretchQuorum(t, ctx, c, o, "bcd") != epoch {
			t.Fatalf("refusal changed MON %s: %v", m.DaemonName, err)
		}
	}
	if _, err := byName["b"].Replace(ctx); err != nil {
		t.Fatal(err)
	}
	waitStretchReady(t, ctx, o)
	checkStretchQuorum(t, ctx, c, o, "bcd")
}

func changeStretchOSDs(t *testing.T, ctx context.Context, c *ceph.Container, o *ceph.Observer) {
	t.Helper()
	add := func(zone string) (*ceph.OSDContainer, error) {
		return c.AddOSD(ctx, ceph.OSDOptions{}.WithPlacement(ceph.OSDConfig{Zone: zone, Host: zone + "-2"}))
	}
	ids := stretchInventory(t, ctx, c, "osd", "ls")
	_, err := add("c")
	requireStretchRefusal(t, err)
	if !bytes.Equal(ids, stretchInventory(t, ctx, c, "osd", "ls")) {
		t.Fatal("refused OSD changed IDs")
	}
	for _, zone := range []string{"a", "b"} {
		osd, err := add(zone)
		if err != nil {
			t.Fatal(err)
		}
		waitStretchReady(t, ctx, o)
		states, err := o.OSDStates(ctx)
		if err != nil || !slices.ContainsFunc(states, func(s ceph.OSDState) bool { return s.ID == osd.ID && s.Up && s.In }) {
			t.Fatalf("OSD %d: %+v %v", osd.ID, states, err)
		}
		waitStretchWeightWarning(t, ctx, o, zone == "a")
	}
}

func waitStretchWeightWarning(t *testing.T, parent context.Context, o *ceph.Observer, want bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	for {
		health, err := o.HealthDetails(ctx)
		if err != nil {
			t.Fatalf("waiting for imbalance warning %v: %v", want, err)
		}
		// Squid before 19.2.7 and Tentacle before 20.2.2 use the older name.
		_, current := health.Checks["STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE"]
		_, older := health.Checks["UNEVEN_WEIGHTS_STRETCH_MODE"]
		if (current || older) == want {
			return
		}
		time.Sleep(time.Second)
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
