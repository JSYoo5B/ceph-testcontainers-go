//go:build all || (integration && features)

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

func testPoolObjectPlacement(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, opts...)
	config := ceph.PoolConfig{Name: "tc-object-map", Application: "rados", PGNum: 8, Replicas: 2, MinSize: 1}
	pool, err := cluster.CreatePool(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	stale, err := cluster.Pool(ctx, config.Name)
	if err != nil {
		t.Fatal(err)
	}
	fsid, err := cluster.Ceph(ctx, "fsid")
	if err != nil {
		t.Fatal(err)
	}
	var before ceph.ObjectPlacement
	for _, size := range []int{2, 3} {
		phase := "seed"
		if size == 3 {
			phase = "verify"
			if err := pool.SetReplication(ctx, 3, 2); err != nil {
				t.Fatal(err)
			}
		}
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
		scoped := checkNativeObjectMap(t, ctx, cluster, pool, "scope", "held", size)
		plain := checkNativeObjectMap(t, ctx, cluster, pool, "", "scope/held", size)
		if scoped.FSID != strings.TrimSpace(string(fsid)) || plain.FSID != scoped.FSID || plain.PoolID != scoped.PoolID || plain.RawPGID == scoped.RawPGID {
			t.Fatalf("namespace control: %+v vs %+v", scoped, plain)
		}
		if size == 2 {
			before = scoped
			checkPlacementCapacity(t, ctx, cluster, client, scoped)
		} else if scoped.OSDMapEpoch <= before.OSDMapEpoch || scoped.PoolID != before.PoolID || scoped.PGID != before.PGID || scoped.RawPGID != before.RawPGID || slices.Equal(scoped.Acting, before.Acting) {
			t.Fatalf("replication change: %+v -> %+v", before, scoped)
		}
		harness.ExecCommand(t, ctx, client, "timeout", "60", "python3", "-c", placementClient, config.Name, phase)
	}
	checkCRUSHChange(t, ctx, cluster, client, pool)
	if err := pool.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	fresh, err := cluster.CreatePool(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := fresh.ObjectPlacement(ctx, "scope", "held")
	if err != nil || replacement.PoolID == before.PoolID {
		t.Fatalf("replacement %+v: %v", replacement, err)
	}
	{
		_, err := stale.ObjectPlacement(ctx, "scope", "held")
		requireRefusal(t, err, "was replaced by another pool")
	}
}

// The two selectors have the same native display name. Keep distinct bytes
// through the replica change and verify both through independent CLI reads.
const placementClient = `import subprocess, sys
for args, key, payload in [(["-N", "scope"], "held", b"tenant"), ([], "scope/held", b"default")]:
    cmd = ["rados", "-p", sys.argv[1]] + args
    if sys.argv[2] == "seed":
        subprocess.run(cmd + ["put", key, "-"], input=payload, check=True)
    if subprocess.check_output(cmd + ["get", key, "-"]) != payload:
        raise RuntimeError("object payload changed")`

func checkNativeObjectMap(t *testing.T, ctx context.Context, cluster *ceph.Container, pool *ceph.Pool, namespace, object string, size int) ceph.ObjectPlacement {
	t.Helper()
	args := []string{"osd", "map", pool.Name, object}
	if namespace != "" {
		args = append(args, namespace)
	}
	// Recovery can advance the map between reads. Compare only like epochs.
	for {
		got, err := pool.ObjectPlacement(ctx, namespace, object)
		if err != nil {
			t.Fatal(err)
		}
		data, err := cluster.Ceph(ctx, append(args, "--format", "json")...)
		if err != nil {
			t.Fatal(err)
		}
		var native struct {
			Epoch         uint32    `json:"epoch"`
			Pool          string    `json:"pool"`
			ID            int64     `json:"pool_id"`
			Object        string    `json:"objname"`
			PG            ceph.PGID `json:"pgid"`
			Raw           ceph.PGID `json:"raw_pgid"`
			Up            []int     `json:"up"`
			Acting        []int     `json:"acting"`
			UpPrimary     int       `json:"up_primary"`
			ActingPrimary int       `json:"acting_primary"`
		}
		if err := json.Unmarshal(data, &native); err != nil {
			t.Fatal(err)
		}
		if got.OSDMapEpoch == native.Epoch && len(native.Acting) == size && len(native.Up) == size {
			if got.PoolName != native.Pool || got.PoolID != native.ID || got.Object != object || got.Namespace != namespace || native.Object != "scope/held" ||
				got.PGID != native.PG || got.RawPGID != native.Raw || !slices.Equal(got.Up, native.Up) || !slices.Equal(got.Acting, native.Acting) ||
				got.UpPrimary != native.UpPrimary || got.ActingPrimary != native.ActingPrimary {
				t.Fatalf("placement %+v, native %+v", got, native)
			}
			t.Logf("placement %+v", got)
			return got
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %d replicas: %+v, native %+v", size, got, native)
		case <-time.After(time.Second):
		}
	}
}

// Write a cohort, then exclude a device known to hold one of its PGs.
// Require clean, populated PG reports on the surviving subtree before reading back.
func checkCRUSHChange(t *testing.T, ctx context.Context, c *ceph.Container, client testcontainers.Container, pool *ceph.Pool) {
	t.Helper()
	if err := pool.SetReplication(ctx, 2, 1); err != nil {
		t.Fatal(err)
	}
	observer := harness.ObserveCluster(c)
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	const cohort = `import sys, rados
with rados.Rados(conffile="/etc/ceph/ceph.conf") as cluster:
    with cluster.open_ioctx(sys.argv[1]) as io:
        for i in range(32):
            key = "placement-%d" % i
            if sys.argv[2] == "seed":
                io.write_full(key, key.encode())
            if io.read(key) != key.encode():
                raise RuntimeError("wrong placement payload")`
	run := func(phase string) {
		harness.ExecCommand(t, ctx, client, "timeout", "60", "python3", "-c", cohort, pool.Name, phase)
	}
	run("seed")
	read := func() ceph.CRUSHHierarchy {
		t.Helper()
		// Peering after a CRUSH edit can advance the OSDMap between the two
		// bracketing reads; that read is retried, any other error fails.
		h, err := observer.CRUSHHierarchy(ctx)
		for errors.Is(err, ceph.ErrSampleChanged) {
			t.Logf("CRUSH hierarchy read raced an OSDMap change; reading again: %v", err)
			h, err = observer.CRUSHHierarchy(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, p := range h.Pools {
			if p.Name == pool.Name && p.Placement != nil && p.Placement.CRUSHRoot == "default" && p.Placement.FailureDomain == "osd" {
				found = true
			}
		}
		if !found {
			t.Fatalf("missing pool rule: %+v", h.Pools)
		}
		return h
	}
	weights := func(h ceph.CRUSHHierarchy) map[int]float64 {
		t.Helper()
		raw, err := c.Ceph(ctx, "osd", "crush", "dump", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var native struct {
			Buckets []struct {
				ID    int
				Items []struct{ ID, Weight int }
			}
		}
		if err := json.Unmarshal(raw, &native); err != nil {
			t.Fatal(err)
		}
		result := map[int]float64{}
		for _, b := range h.Buckets {
			if b.Class != "" || b.Type != "host" {
				continue
			}
			for _, item := range b.Children {
				for _, n := range native.Buckets {
					if n.ID == b.ID {
						for _, edge := range n.Items {
							if edge.ID == item.ID && float64(edge.Weight)/65536 == item.Weight {
								result[item.ID] = item.Weight
							}
						}
					}
				}
			}
		}
		if len(result) != 3 {
			t.Fatalf("incomplete native branch comparison: %v", result)
		}
		return result
	}
	if _, err := c.Ceph(ctx, "osd", "crush", "add-bucket", "spare", "host"); err != nil {
		t.Fatal(err)
	}
	before := read()
	if !slices.ContainsFunc(before.Buckets, func(b ceph.CRUSHBucket) bool { return b.Name == "spare" && b.Type == "host" && len(b.Children) == 0 }) {
		t.Fatal("missing detached host")
	}
	original := weights(before)
	initial := populatedPGs(t, ctx, c, pool, before)
	var target int
	for _, pg := range initial {
		target = pg.Acting[0]
		break
	}
	if _, err := c.Ceph(ctx, "osd", "crush", "reweight", fmt.Sprintf("osd.%d", target), "0"); err != nil {
		t.Fatal(err)
	}
	after := read()
	current := weights(after)
	if before.FSID != after.FSID || before.Epoch >= after.Epoch || original[target] <= 0 || current[target] != 0 || !slices.Equal(before.Devices, after.Devices) {
		t.Fatalf("unexpected CRUSH change: %v -> %v", original, current)
	}
	for id, w := range original {
		if id != target && current[id] != w {
			t.Fatalf("unrelated weight changed for %d", id)
		}
	}
	final := populatedPGs(t, ctx, c, pool, after)
	moved := 0
	for id, old := range initial {
		pg, ok := final[id]
		if !ok || pg.Stats.Objects != old.Stats.Objects || slices.Contains(pg.Acting, target) {
			t.Fatalf("unexpected PG movement %+v -> %+v", old, pg)
		}
		if slices.Contains(old.Acting, target) {
			moved++
		}
	}
	if moved == 0 {
		t.Fatal("no populated PG changed membership")
	}
	run("verify")
	checkNativeObjectMap(t, ctx, c, pool, "scope", "held", 2)
	harness.ExecCommand(t, ctx, client, "timeout", "60", "python3", "-c", placementClient, pool.Name, "verify")
	t.Logf("CRUSH epoch %d -> %d, weights %v -> %v, moved %d/%d populated PGs", before.Epoch, after.Epoch, original, current, moved, len(initial))
	// Restore the default branch before the replacement pool is created.
	if _, err := c.Ceph(ctx, "osd", "crush", "reweight", fmt.Sprintf("osd.%d", target), fmt.Sprint(original[target])); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
}

func populatedPGs(t *testing.T, ctx context.Context, c *ceph.Container, pool *ceph.Pool, h ceph.CRUSHHierarchy) map[ceph.PGID]ceph.PGState {
	t.Helper()
	var rule ceph.CRUSHPool
	for _, p := range h.Pools {
		if p.Name == pool.Name {
			rule = p
		}
	}
	buckets := map[int]ceph.CRUSHBucket{}
	for _, b := range h.Buckets {
		buckets[b.ID] = b
	}
	eligible := map[int]bool{}
	var walk func(ceph.CRUSHBucket)
	walk = func(b ceph.CRUSHBucket) {
		for _, edge := range b.Children {
			if edge.Weight <= 0 {
				continue
			}
			if edge.ID < 0 {
				walk(buckets[edge.ID])
			} else {
				eligible[edge.ID] = true
			}
		}
	}
	for _, b := range h.Buckets {
		if b.Type == "root" && b.Name == rule.Placement.CRUSHRoot && b.Class == "" {
			walk(b)
		}
	}
	for {
		s, err := pool.PGs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if s.FSID != h.FSID || s.PoolAfter.ID != rule.ID || s.PoolAfter.CRUSHRuleID != rule.RuleID {
			t.Fatal("PGs from a different pool or rule")
		}
		result := map[ceph.PGID]ceph.PGState{}
		var total int64
		for _, pg := range s.PGs {
			if pg.StatsInvalid || pg.Stats.Objects <= 0 || pg.State != "active+clean" || len(pg.Acting) != 2 || !slices.Equal(pg.Up, pg.Acting) {
				continue
			}
			if pg.ReportedEpoch < h.Epoch && !confirmPlacementPG(t, ctx, c, pg, h.Epoch) {
				continue
			}
			a, b := pg.Acting[0], pg.Acting[1]
			if a == b || !eligible[a] || !eligible[b] {
				t.Fatalf("acting set outside distinct rule devices: %+v, eligible %v", pg, eligible)
			}
			total += pg.Stats.Objects
			result[pg.PGID] = pg
		}
		if total == 34 && len(result) > 1 {
			return result
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for 34 objects in clean PGs, got %d: %+v", total, s.PGs)
		case <-time.After(time.Second):
		}
	}
}

// Quincy can keep the previous MGR report for an unchanged PG after a
// CRUSH edit. Require the serving OSD to corroborate that report at the
// new epoch before counting its objects.
func confirmPlacementPG(t *testing.T, ctx context.Context, c *ceph.Container, pg ceph.PGState, epoch uint32) bool {
	t.Helper()
	data, err := c.Ceph(ctx, "pg", string(pg.PGID), "query", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var live struct {
		Epoch      uint32
		State      string
		Up, Acting []int
		Info       struct {
			PGID  ceph.PGID
			Stats struct {
				Reported uint32 `json:"reported_epoch"`
				Invalid  *bool  `json:"stats_invalid"`
				Sum      struct {
					Objects int64 `json:"num_objects"`
				} `json:"stat_sum"`
			}
		}
	}
	if err := json.Unmarshal(data, &live); err != nil || live.Info.PGID != pg.PGID || live.Info.Stats.Invalid == nil {
		t.Fatalf("invalid live query for PG %s: %v", pg.PGID, err)
	}
	stats := live.Info.Stats
	return live.Epoch >= epoch && stats.Reported >= epoch && !*stats.Invalid && stats.Sum.Objects == pg.Stats.Objects &&
		live.State == pg.State && slices.Equal(live.Up, pg.Up) && slices.Equal(live.Acting, pg.Acting)
}
