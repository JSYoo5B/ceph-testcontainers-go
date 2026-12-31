package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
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
	if pool.CRUSHRule != "tc-stretch" || seen[".mgr"] != managerPoolEnabled(t, ctx, cluster) || !seen["initial"] || !seen[pool.Name] {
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
	sites := []struct {
		zone               string
		lose               func(context.Context, *ceph.Container, string) (*fault.ZoneLease, error)
		survivor, restored testcontainers.Container
	}{{"a", fault.IsolateZone, b, a}, {"b", fault.CrashZone, a, b}}
	if changes {
		sites = sites[:1]
		if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityMONRankRemoval) {
			t.Log("site outage left out: after the removal of mon.a, the MON elections of this release may not end when a site returns")
			sites = nil
		}
	}
	for _, site := range sites {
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
	want := strings.Split(names, "")
	got, err := (expect.Monitors{Members: want, Quorum: want}).Evaluate(q)
	if err != nil || !got.Matched {
		t.Fatalf("want quorum %s, election %d: %v (%v)", names, q.ElectionEpoch, got.Mismatches, err)
	}
	if err := stretchLocations(stretchInventory(t, ctx, c, "mon", "dump"), q.MonMapEpoch, want); err != nil {
		t.Fatal(err)
	}
	return q.MonMapEpoch
}

func stretchLocations(data []byte, epoch uint64, names []string) error {
	var dump struct {
		Epoch uint64
		Mons  []struct {
			Name     string
			Location any `json:"crush_location"`
		}
	}
	if err := json.Unmarshal(data, &dump); err != nil {
		return err
	}
	if dump.Epoch != epoch || epoch == 0 || len(dump.Mons) != len(names) {
		return fmt.Errorf("want monmap %d with %v, got epoch %d with %d members", epoch, names, dump.Epoch, len(dump.Mons))
	}
	want := map[string]string{"a": "a", "b": "b", "c": "c", "d": "a"}
	for _, m := range dump.Mons {
		zone, ok := want[m.Name]
		if !ok || !slices.Contains(names, m.Name) {
			return fmt.Errorf("unexpected or duplicate MON %q", m.Name)
		}
		delete(want, m.Name)
		// Older patches print the location as a string, later ones as an array.
		text, array := "{zone="+zone+"}", []any{map[string]any{"key": "zone", "val": zone}}
		if m.Location != any(text) && !reflect.DeepEqual(m.Location, any(array)) {
			return fmt.Errorf("mon.%s: expected only zone=%s in crush_location", m.Name, zone)
		}
	}
	return nil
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
	b, err := byName["b"].Replace(ctx)
	defer func() {
		if t.Failed() && b != nil && b.Container != nil {
			diag, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer stop()
			local, err := b.LocalStatus(diag)
			if err != nil {
				t.Logf("replacement mon.b local status unavailable: %T", err)
				return
			}
			t.Logf("replacement mon.b state=%s election=%d monmap=%d members=%v quorum=%v",
				local.State, local.ElectionEpoch, local.MonMapEpoch, local.Members, local.QuorumNames)
		}
	}()
	if err != nil {
		t.Fatal(err)
	}
	phase, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	err = waitStretchReplacement(t, phase, o.QuorumStatus, func() []byte {
		waitStretchReady(t, phase, o)
		return stretchInventory(t, phase, c, "mon", "dump")
	})
	if err != nil {
		t.Fatalf("waiting for b,c,d after replacing mon.b: %v", err)
	}
}

// Replace can observe b in a partial quorum. Require the full quorum on both
// sides of the readiness checks in one election, without replaying Replace.
func waitStretchReplacement(t *testing.T, ctx context.Context, read func(context.Context) (ceph.QuorumStatus, error), readyAndDump func() []byte) error {
	t.Helper()
	names := []string{"b", "c", "d"}
	want := expect.Monitors{Members: names, Quorum: names}
	var last string
	sample := func() (ceph.QuorumStatus, bool, error) {
		q, err := read(ctx)
		if err != nil {
			return q, false, clusterutil.OperationError(ctx, "read replacement quorum", err)
		}
		got, err := want.Evaluate(q)
		if err != nil {
			return q, false, clusterutil.OperationError(ctx, "invalid replacement quorum", err)
		}
		summary := fmt.Sprintf("election=%d leader=%s monmap=%d quorum=%v mismatches=%v",
			q.ElectionEpoch, q.Leader, q.MonMapEpoch, q.QuorumNames, got.Mismatches)
		if summary != last {
			t.Logf("after replacing mon.b: %s", summary)
			last = summary
		}
		return q, got.Matched && q.ElectionEpoch != 0 && slices.Contains(names, q.Leader), nil
	}
	return clusterutil.Poll(ctx, func() (bool, error) {
		before, full, err := sample()
		if err != nil || !full {
			return false, err
		}
		dump := readyAndDump()
		after, full, err := sample()
		if err != nil || !full || before.ElectionEpoch != after.ElectionEpoch || before.Leader != after.Leader ||
			before.MonMapEpoch != after.MonMapEpoch || before.MonMap.FSID != after.MonMap.FSID {
			return false, err
		}
		err = stretchLocations(dump, after.MonMapEpoch, names)
		return err == nil, err
	})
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
	supported := harness.CapabilitySupported(t, ctx, c, harness.CapabilityStretchWeightWarning)
	before := readStretchWeights(t, ctx, o)
	if before.a != before.b {
		t.Fatalf("initial stretch weights differ: %+v", before)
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
		after := readStretchWeights(t, ctx, o)
		if !after.matchesAddition(before, zone) {
			t.Fatalf("unexpected CRUSH weights after adding osd.%d to %s: %+v -> %+v", osd.ID, zone, before, after)
		}
		want := supported && zone == "a"
		phase, cancel := context.WithTimeout(ctx, time.Minute)
		codes, err := waitStretchWeightWarning(phase, o.HealthDetails, want)
		cancel()
		t.Logf("added osd.%d to %s: CRUSH weights %+v -> %+v, warning supported=%t want=%t, last successful health codes=%s",
			osd.ID, zone, before, after, supported, want, codes)
		if err != nil {
			t.Fatalf("waiting for stretch weight warning: %v", err)
		}
		before = after
	}
}

type stretchWeights struct{ a, b float64 }

func (w stretchWeights) matchesAddition(before stretchWeights, zone string) bool {
	if zone == "a" {
		return w.a > before.a && w.b == before.b && w.a > w.b
	}
	return w.b > before.b && w.a == before.a && w.a == w.b
}

func readStretchWeights(t *testing.T, parent context.Context, o *ceph.Observer) stretchWeights {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	h, err := o.CRUSHHierarchy(ctx)
	for errors.Is(err, ceph.ErrSampleChanged) && ctx.Err() == nil {
		h, err = o.CRUSHHierarchy(ctx)
	}
	if err != nil {
		t.Fatalf("read stretch CRUSH weights: %v", err)
	}
	weights, err := stretchZoneWeights(h)
	if err != nil {
		t.Fatalf("CRUSH at epoch %d: %v", h.Epoch, err)
	}
	return weights
}

// The default root precedes its zones in this map. Ceph's get_item_weight
// sees the root's edge weights first. Rounding in a crushtool round trip
// can leave a zone's own total one unit away from its edge weight.
func stretchZoneWeights(h ceph.CRUSHHierarchy) (stretchWeights, error) {
	var children []ceph.CRUSHChild
	zones := map[int]string{}
	for _, bucket := range h.Buckets {
		if bucket.Type == "root" && bucket.Name == "default" {
			children = bucket.Children
		}
		if bucket.Type == "zone" && bucket.Class == "" {
			zones[bucket.ID] = bucket.Name
		}
	}
	weights := map[string]float64{}
	for _, child := range children {
		weights[zones[child.ID]] = child.Weight
	}
	if len(children) != 2 || weights["a"] <= 0 || weights["b"] <= 0 {
		return stretchWeights{}, fmt.Errorf("expected positive CRUSH weights for zones a and b under default, got %v", weights)
	}
	return stretchWeights{weights["a"], weights["b"]}, nil
}

func waitStretchWeightWarning(ctx context.Context, read func(context.Context) (ceph.HealthSnapshot, error), want bool) (string, error) {
	last := "unavailable"
	for {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		health, err := read(ctx)
		if err != nil {
			return last, fmt.Errorf("health query failed: %w", err)
		}
		last = fmt.Sprint(slices.Sorted(maps.Keys(health.Checks)))
		_, current := health.Checks["STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE"]
		_, older := health.Checks["UNEVEN_WEIGHTS_STRETCH_MODE"]
		if (current || older) == want {
			return last, nil
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(time.Second):
		}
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
