package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestErasureCodedPools(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, client := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)))
	metadata, err := cluster.CreatePool(ctx, ceph.PoolConfig{
		Name: "tc-rbd-metadata", PGNum: 8, Replicas: 2, MinSize: 1, Application: "rbd",
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := cluster.CreatePool(ctx, ceph.PoolConfig{
		Name: "tc-ec-data", PGNum: 8, MinSize: 3, Application: "rbd",
		ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	for _, pool := range []*ceph.Pool{metadata, data} {
		output, err := cluster.Ceph(ctx, "osd", "pool", "get", pool.Name, "all", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var settings struct {
			Size              int    `json:"size"`
			MinSize           int    `json:"min_size"`
			PGNum             int    `json:"pg_num"`
			PGAutoscaleMode   string `json:"pg_autoscale_mode"`
			CRUSHRule         string `json:"crush_rule"`
			AllowECOverwrites bool   `json:"allow_ec_overwrites"`
		}
		if err := json.Unmarshal(output, &settings); err != nil {
			t.Fatal(err)
		}
		expectedSize := pool.Replicas
		if pool.ErasureCode != nil {
			expectedSize = pool.ErasureCode.K + pool.ErasureCode.M
		}
		if settings.Size != expectedSize || settings.MinSize != pool.MinSize || settings.PGNum != 8 || settings.PGAutoscaleMode != "off" || settings.CRUSHRule != pool.CRUSHRule {
			t.Fatalf("pool %s lost requested layout: %s", pool.Name, output)
		}
		if pool.ErasureCode != nil && !settings.AllowECOverwrites {
			t.Fatal("EC pool did not enable partial overwrites")
		}
		output, err = cluster.Ceph(ctx, "osd", "pool", "application", "get", pool.Name, "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var applications map[string]json.RawMessage
		if err := json.Unmarshal(output, &applications); err != nil || applications["rbd"] == nil {
			t.Fatalf("pool %s lacks the RBD application: %s error=%v", pool.Name, output, err)
		}
	}
	output, err := cluster.Ceph(ctx, "osd", "erasure-code-profile", "get", data.ErasureCodeProfile, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var profile map[string]string
	if err := json.Unmarshal(output, &profile); err != nil {
		t.Fatal(err)
	}
	if profile["k"] != "2" || profile["m"] != "1" || profile["plugin"] != "jerasure" || profile["crush-failure-domain"] != "osd" {
		t.Fatalf("EC profile does not match the file-backed fixture: %s", output)
	}
	// Both processes use native librados/librbd. A fresh process reads the
	// retained bytes and snapshot through a new session, then deletes them.
	for _, phase := range []string{"seed", "verify"} {
		harness.ExecCommand(t, ctx, client, "python3", "-c", erasurePoolClientScript, metadata.Name, data.Name, phase)
	}
	t.Log("native EC RADOS partial overwrites and RBD with replicated metadata/EC data: bytes and snapshot retained in a fresh session, then removed")
	checkPoolRemoval(t, ctx, cluster, data, metadata)
}

// checkPoolRemoval removes both pools with their fixture CRUSH rules and EC
// profile, then proves the names are reusable and deletion stays disabled.
func checkPoolRemoval(t *testing.T, ctx context.Context, cluster *ceph.Container, pools ...*ceph.Pool) {
	t.Helper()
	const native = "tc-native"
	harness.CephCommand(t, ctx, cluster, "osd", "pool", "create", native, "1")
	unowned := harness.PoolHandle(t, ctx, cluster, native)
	if err := unowned.Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "not created by CreatePool") {
		t.Fatalf("removal of a pool that CreatePool did not create: %v", err)
	}
	for _, pool := range pools {
		if err := pool.Remove(ctx); err != nil {
			t.Fatalf("remove pool %s: %v", pool.Name, err)
		}
		if err := pool.Remove(ctx); err == nil {
			t.Fatalf("second removal of %s succeeded", pool.Name)
		}
	}
	states, err := harness.ObserveCluster(cluster).Pools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string][]string{}
	for _, args := range [][]string{{"osd", "crush", "rule", "ls"}, {"osd", "erasure-code-profile", "ls"}} {
		data, err := cluster.Ceph(ctx, append(args, "--format", "json")...)
		if err != nil {
			t.Fatal(err)
		}
		var list []string
		if err := json.Unmarshal(data, &list); err != nil {
			t.Fatal(err)
		}
		names[args[1]] = list
	}
	for _, pool := range pools {
		for _, state := range states {
			if state.Name == pool.Name {
				t.Fatalf("pool %s still exists", pool.Name)
			}
		}
		if slices.Contains(names["crush"], pool.CRUSHRule) || (pool.ErasureCodeProfile != "" && slices.Contains(names["erasure-code-profile"], pool.ErasureCodeProfile)) {
			t.Fatalf("pool %s left rule/profile behind: %v", pool.Name, names)
		}
	}
	entries, err := harness.ObserveCluster(cluster).Configuration(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name == "mon_allow_pool_delete" {
			t.Fatalf("pool deletion permission was left enabled: %+v", entry)
		}
	}
	var refused *ceph.NativeFailure
	if _, err := cluster.Ceph(ctx, "osd", "pool", "rm", native, native, "--yes-i-really-really-mean-it"); !errors.As(err, &refused) || refused.Errno != "EPERM" {
		t.Fatalf("native pool deletion after RemovePool: %v, want EPERM", err)
	}
	if _, err := unowned.Status(ctx); err != nil {
		t.Fatalf("the refused removals did not keep pool %s: %v", native, err)
	}
	recreated, err := cluster.CreatePool(ctx, pools[0].PoolConfig)
	if err != nil {
		t.Fatalf("recreate removed pool %s: %v", pools[0].Name, err)
	}
	if _, err := cluster.Ceph(ctx, "config", "set", "mon", "mon_allow_pool_delete", "false"); err != nil {
		t.Fatalf("set an explicit false pool deletion baseline: %v", err)
	}
	if err := recreated.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	entries, err = harness.ObserveCluster(cluster).Configuration(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(entries, func(entry ceph.ConfigEntry) bool {
		return entry.Section == "mon" && entry.Mask == "" && entry.Name == "mon_allow_pool_delete" && entry.Value == "false"
	}) {
		t.Fatal("pool removal did not restore the explicit false permission")
	}
	t.Logf("RemovePool removed %d pools with their CRUSH rules and EC profile, refused a native pool and repeats, restored mon_allow_pool_delete and allowed name reuse", len(pools))
}
