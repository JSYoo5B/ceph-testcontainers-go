//go:build all || (integration && features)

package integration_test

import (
	"context"
	"encoding/json"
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
		scoped := checkNativeObjectMap(t, ctx, cluster, pool, "held", "scope", size)
		plain := checkNativeObjectMap(t, ctx, cluster, pool, "scope/held", "", size)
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
	replacement, err := fresh.ObjectPlacement(ctx, "held", "scope")
	if err != nil || replacement.PoolID == before.PoolID {
		t.Fatalf("replacement %+v: %v", replacement, err)
	}
	{
		_, err := stale.ObjectPlacement(ctx, "held", "scope")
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

func checkNativeObjectMap(t *testing.T, ctx context.Context, cluster *ceph.Container, pool *ceph.Pool, object, namespace string, size int) ceph.ObjectPlacement {
	t.Helper()
	args := []string{"osd", "map", pool.Name, object}
	if namespace != "" {
		args = append(args, namespace)
	}
	// Recovery can advance the map between reads. Compare only like epochs.
	for {
		got, err := pool.ObjectPlacement(ctx, object, namespace)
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

// The disposable cluster keeps three replicas. A weight change can reorder
// them without moving a particular PG, so verify placement and bytes separately.
func checkCRUSHChange(t *testing.T, ctx context.Context, c *ceph.Container, client testcontainers.Container, pool *ceph.Pool) {
	t.Helper()
	observer := harness.ObserveCluster(c)
	read := func() ceph.CRUSHHierarchy {
		t.Helper()
		h, err := observer.CRUSHHierarchy(ctx)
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
	before := read()
	original := weights(before)
	if _, err := c.Ceph(ctx, "osd", "crush", "reweight", "osd.1", "0.002"); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	after := read()
	current := weights(after)
	if before.FSID != after.FSID || before.Epoch >= after.Epoch || original[0] != current[0] || original[1] == current[1] || !slices.Equal(before.Devices, after.Devices) {
		t.Fatalf("unexpected CRUSH change: %v -> %v", original, current)
	}
	checkNativeObjectMap(t, ctx, c, pool, "held", "scope", 3)
	harness.ExecCommand(t, ctx, client, "timeout", "60", "python3", "-c", placementClient, pool.Name, "verify")
	t.Logf("CRUSH epoch %d -> %d, weights %v -> %v", before.Epoch, after.Epoch, original, current)
}
