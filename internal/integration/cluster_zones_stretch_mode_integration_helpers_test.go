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
	t.Run("whole-site", testStretchWholeSite)
}

// testStretchWholeSite loses each data site once, by isolation and by crash.
func testStretchWholeSite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	cluster, obs := startStretchMode(t, ctx)
	f := createStretchPool(t, ctx, cluster, obs)
	isolateA, crashB := stretchSites(t, ctx, cluster)
	for _, site := range []stretchSite{isolateA, crashB} {
		t.Run("zone "+site.zone, func(t *testing.T) {
			lease := f.lose(t, ctx, site)
			f.restore(t, ctx, site, lease)
		})
	}
}

// testStretchModeTopologyChanges changes the MONs, OSDs and pools of a cluster
// in stretch mode. Each step starts from the topology that the last one left.
func testStretchModeTopologyChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	cluster, obs := startStretchMode(t, ctx)
	changeStretchMonitors(t, ctx, cluster, obs)
	changeStretchOSDs(t, ctx, cluster, obs)
	f := createStretchPool(t, ctx, cluster, obs)
	if harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityMONRankRemoval) {
		site, _ := stretchSites(t, ctx, cluster)
		lease := f.lose(t, ctx, site)
		refuseDegradedStretchPool(t, ctx, cluster)
		f.restore(t, ctx, site, lease)
	} else {
		t.Log("site outage left out: after the removal of mon.a, the MON elections of this release may not end when a site returns")
	}
	f.removePool(t, ctx)
}

func startStretchMode(t *testing.T, ctx context.Context) (*ceph.Container, *ceph.Observer) {
	t.Helper()
	cluster := newStretchCluster(t, ceph.NetworkConfig{})
	obs := harness.ObserveCluster(cluster)
	checkStretchState(t, ctx, obs, false, false)
	return cluster, obs
}

// stretchFixture is a healthy cluster in stretch mode with the pool "objects".
type stretchFixture struct {
	cluster *ceph.Container
	obs     *ceph.Observer
	pool    *ceph.Pool
	// pools are all pools, which use the CRUSH rule.
	pools []*ceph.Pool
	rule  int
}

// createStretchPool adds the pool "objects", checks that every pool follows
// stretch mode and that conflicting pools are refused without a trace.
func createStretchPool(t *testing.T, ctx context.Context, cluster *ceph.Container, obs *ceph.Observer) *stretchFixture {
	t.Helper()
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
	return &stretchFixture{cluster: cluster, obs: obs, pool: pool, pools: after, rule: rule}
}

// stretchSite is a data site to lose and the clients of both sites.
type stretchSite struct {
	zone               string
	lose               func(context.Context, *ceph.Container, string) (*fault.ZoneLease, error)
	survivor, restored testcontainers.Container
}

// stretchSites returns the isolation of site a and the crash of site b.
func stretchSites(t *testing.T, ctx context.Context, cluster *ceph.Container) (isolateA, crashB stretchSite) {
	t.Helper()
	a, b := harness.RegionalClient(t, ctx, cluster, "a"), harness.RegionalClient(t, ctx, cluster, "b")
	return stretchSite{"a", fault.IsolateZone, b, a}, stretchSite{"b", fault.CrashZone, a, b}
}

// objects are written before and during the outage of the site.
func (s stretchSite) objects() (before, during string) {
	return "before-" + s.zone, "during-" + s.zone
}

func (s stretchSite) put(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	harness.ExecOutput(t, ctx, s.survivor, "sh", "-ec", `printf '%s' "$1" | rados -p objects put "$1" -`, "sh", name)
}

// lose takes the site away and checks that the surviving site keeps serving
// writes in degraded stretch mode.
func (f *stretchFixture) lose(t *testing.T, ctx context.Context, site stretchSite) *fault.ZoneLease {
	t.Helper()
	before, during := site.objects()
	site.put(t, ctx, before)
	lease, err := site.lose(ctx, f.cluster, site.zone)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.obs.WaitForStretchDegraded(ctx); err != nil {
		t.Fatal(err)
	}
	checkStretchState(t, ctx, f.obs, true, false)
	checkStretchPoolState(t, ctx, f.pool, 1)
	site.put(t, ctx, during)
	return lease
}

// restore brings the site back and reads both objects from it.
func (f *stretchFixture) restore(t *testing.T, ctx context.Context, site stretchSite, lease *fault.ZoneLease) {
	t.Helper()
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	checkStretchState(t, ctx, f.obs, true, true)
	checkStretchPoolState(t, ctx, f.pool, 1)
	waitStretchReady(t, ctx, f.obs)
	checkStretchPoolState(t, ctx, f.pool, 2)
	before, during := site.objects()
	for _, name := range []string{before, during} {
		got := harness.TopologyExecOutput(t, ctx, site.restored, "rados", "-p", f.pool.Name, "get", name, "-")
		if string(got) != name {
			t.Fatalf("restored %s read %q for %q", site.zone, got, name)
		}
	}
	t.Logf("site %s restored, both objects match", site.zone)
}

// refuseDegradedStretchPool checks that a cluster that lost a site refuses a
// new pool and keeps its pools.
func refuseDegradedStretchPool(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	names := stretchInventory(t, ctx, cluster, "osd", "pool", "ls")
	_, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "degraded"})
	requireStretchRefusal(t, err)
	if !bytes.Equal(names, stretchInventory(t, ctx, cluster, "osd", "pool", "ls")) {
		t.Fatal("degraded creation changed pools")
	}
}

// removePool removes the pool "objects" and checks that the others and their
// rule stay. The manager's pool cannot be removed.
func (f *stretchFixture) removePool(t *testing.T, ctx context.Context) {
	t.Helper()
	for _, p := range f.pools {
		if p.Name == ".mgr" {
			requireStretchRefusal(t, p.Remove(ctx))
		}
	}
	if err := f.pool.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	waitStretchReady(t, ctx, f.obs)
	remaining, err := f.obs.Pools(ctx)
	if err != nil || len(remaining) != len(f.pools)-1 {
		t.Fatalf("remaining pools: %v %v", remaining, err)
	}
	for _, p := range remaining {
		if p.Name == f.pool.Name || checkStretchPoolState(t, ctx, p, 2) != f.rule {
			t.Fatalf("unexpected pool after removal: %s", p.Name)
		}
	}
	stretchInventory(t, ctx, f.cluster, "osd", "crush", "rule", "dump", "tc-stretch")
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
	mons, err := c.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	settleStretchMonitors(t, ctx, c, o, "adding mon.d", mons)
	byName := map[string]*ceph.MonitorContainer{}
	for _, m := range mons {
		byName[m.DaemonName] = m
	}
	if err := byName["a"].Remove(ctx); err != nil {
		t.Fatal(err)
	}
	remaining := []*ceph.MonitorContainer{byName["b"], byName["c"], d}
	epoch = settleStretchMonitors(t, ctx, c, o, "removing mon.a", remaining)
	started := stretchMonitorStarts(t, ctx, remaining)
	for _, m := range []*ceph.MonitorContainer{byName["c"], d} {
		requireStretchRefusal(t, m.Remove(ctx))
		// An election can start on its own, so read the monmap and the
		// containers here, which only an accepted removal would change.
		if err := stretchLocations(stretchInventory(t, ctx, c, "mon", "dump"), epoch, []string{"b", "c", "d"}); err != nil {
			t.Fatalf("after refused removal of mon.%s: %v", m.DaemonName, err)
		}
		if got := stretchMonitorStarts(t, ctx, remaining); !maps.Equal(got, started) {
			t.Fatalf("refused removal of mon.%s changed MON start times: %v -> %v", m.DaemonName, started, got)
		}
	}
	b, err := byName["b"].Replace(ctx)
	if err != nil {
		logStretchMonitors(t, ctx, "replacing mon.b", []*ceph.MonitorContainer{b})
		t.Fatal(err)
	}
	settleStretchMonitors(t, ctx, c, o, "replacing mon.b", []*ceph.MonitorContainer{b, byName["c"], d})
}

func stretchMonitorStarts(t *testing.T, ctx context.Context, mons []*ceph.MonitorContainer) map[string]string {
	t.Helper()
	starts := map[string]string{}
	for _, m := range mons {
		state, err := m.State(ctx)
		if err != nil || !state.Running {
			t.Fatalf("mon.%s is not running: %v", m.DaemonName, err)
		}
		starts[m.DaemonName] = state.StartedAt
	}
	return starts
}

func logStretchMonitors(t *testing.T, ctx context.Context, phase string, mons []*ceph.MonitorContainer) {
	t.Helper()
	for _, m := range mons {
		if m == nil || m.Container == nil {
			continue
		}
		diag, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		local, err := m.LocalStatus(diag)
		stop()
		if err != nil {
			t.Logf("after %s: mon.%s local status unavailable: %T", phase, m.DaemonName, err)
			continue
		}
		t.Logf("after %s: mon.%s state=%s election=%d monmap=%d members=%v quorum=%v", phase, m.DaemonName,
			local.State, local.ElectionEpoch, local.MonMapEpoch, local.Members, local.QuorumNames)
	}
}

// settleStretchMonitors waits until exactly mons form the monmap and the
// quorum of a ready cluster, and returns the epoch of that monmap. On failure
// it logs what each of them reports locally.
func settleStretchMonitors(t *testing.T, parent context.Context, c *ceph.Container, o *ceph.Observer, phase string, mons []*ceph.MonitorContainer) uint64 {
	t.Helper()
	defer func() {
		if t.Failed() {
			logStretchMonitors(t, parent, phase, mons)
		}
	}()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	var names []string
	for _, m := range mons {
		names = append(names, m.DaemonName)
	}
	epoch, err := waitStretchQuorum(t, ctx, phase, names, o.QuorumStatus, func() []byte {
		waitStretchReady(t, ctx, o)
		return stretchInventory(t, ctx, c, "mon", "dump")
	})
	if err != nil {
		t.Fatalf("waiting for quorum %v after %s: %v", names, phase, err)
	}
	return epoch
}

// A membership change can return, and the cluster report ready, while a MON is
// still electing. Require the full quorum on both sides of the readiness
// checks in one election, without repeating the change.
func waitStretchQuorum(t *testing.T, ctx context.Context, phase string, names []string, read func(context.Context) (ceph.QuorumStatus, error), readyAndDump func() []byte) (uint64, error) {
	t.Helper()
	want := expect.Monitors{Members: names, Quorum: names}
	var last string
	sample := func() (ceph.QuorumStatus, bool, error) {
		q, err := read(ctx)
		if err != nil {
			return q, false, clusterutil.OperationError(ctx, "read stretch quorum", err)
		}
		got, err := want.Evaluate(q)
		if err != nil {
			return q, false, clusterutil.OperationError(ctx, "invalid stretch quorum", err)
		}
		summary := fmt.Sprintf("election=%d leader=%s monmap=%d quorum=%v mismatches=%v",
			q.ElectionEpoch, q.Leader, q.MonMapEpoch, q.QuorumNames, got.Mismatches)
		if summary != last {
			t.Logf("after %s: %s", phase, summary)
			last = summary
		}
		return q, got.Matched && q.ElectionEpoch != 0 && slices.Contains(names, q.Leader), nil
	}
	var epoch uint64
	err := clusterutil.Poll(ctx, func() (bool, error) {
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
		epoch = after.MonMapEpoch
		err = stretchLocations(dump, epoch, names)
		return err == nil, err
	})
	return epoch, err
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
