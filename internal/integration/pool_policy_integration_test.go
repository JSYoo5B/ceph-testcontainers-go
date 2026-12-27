//go:build all || (integration && (!ci || (ci_short && (!ci_batch || ci_batch_default))))

//ci: timeout=20m job-timeout=35 image-roles=essential,client,cephfs,rgw architecture=arm64

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// checkSettledPoolOverrides restores overrides whose write the MON refused with
// ERANGE or whose caller gave up while the write ran.
func checkSettledPoolOverrides(t *testing.T, ctx context.Context, cluster *ceph.Container, pool *ceph.Pool) {
	t.Helper()
	initial, err := pool.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	refused, err := pool.OverridePGCount(ctx, 65536)
	var native *ceph.NativeFailure
	if refused == nil || !errors.As(err, &native) || native.Errno != "ERANGE" {
		t.Fatalf("PG count above the native limit: handle=%v err=%v", refused, err)
	}
	if err := refused.Restore(ctx); err != nil {
		t.Fatalf("restore after the native ERANGE refusal: %v", err)
	}
	// The override can finish before the observer sees its first write. Such an
	// attempt shows an ordinary restoration only.
	const attempts = 10
	canceled := false
	for attempt := 1; attempt <= attempts && !canceled; attempt++ {
		canceled = cancelQuotaOverride(t, ctx, cluster, pool)
		t.Logf("quota override attempt %d: canceled after its first write: %t", attempt, canceled)
	}
	if !canceled {
		t.Fatalf("no quota override was canceled after its first write in %d attempts", attempts)
	}
	if current, err := pool.Status(ctx); err != nil || current.Quota != initial.Quota || current.PGNumTarget != initial.PGNumTarget {
		t.Fatalf("settled overrides left %+v, want %+v: %v", current, initial, err)
	}
}

// cancelQuotaOverride cancels a quota override once the MONs show its first
// write, restores it and reports whether the call returned the cancellation.
func cancelQuotaOverride(t *testing.T, ctx context.Context, cluster *ceph.Container, pool *ceph.Pool) bool {
	t.Helper()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	returned, observer := make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			select {
			case <-returned:
				observer <- nil
				return
			default:
			}
			data, err := cluster.Ceph(ctx, "osd", "pool", "get-quota", pool.Name, "--format", "json")
			if err != nil {
				observer <- err
				return
			}
			if strings.Contains(string(data), `"quota_max_objects":20000`) {
				cancel()
				observer <- nil
				return
			}
		}
	}()
	quota, err := pool.OverrideQuota(call, ceph.PoolQuota{MaxObjects: 20000, MaxBytes: 1 << 40})
	close(returned)
	observed := <-observer
	if quota == nil {
		t.Fatalf("quota override: %v", err)
	}
	if restoreErr := quota.Restore(ctx); restoreErr != nil {
		t.Fatalf("restore after %v: %v", err, restoreErr)
	}
	if observed != nil {
		t.Fatalf("observe the first quota write: %v", observed)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("quota override failed without its cancellation: %v", err)
	}
	return err != nil
}

// checkRemovedPoolOverride restores an override after its pool was removed and
// the name was used again.
func checkRemovedPoolOverride(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	config := ceph.PoolConfig{Name: "tc-removed", Application: "rados", Replicas: 2, MinSize: 1}
	pool, err := cluster.CreatePool(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	quota, err := pool.OverrideQuota(ctx, ceph.PoolQuota{MaxObjects: 10000})
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	reused, err := cluster.CreatePool(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	// The value that the override applied is the new pool's own setting.
	if err := reused.SetQuota(ctx, ceph.PoolQuota{MaxObjects: 10000}); err != nil {
		t.Fatal(err)
	}
	if err := quota.Restore(ctx); err != nil {
		t.Fatalf("restore after the pool removal: %v", err)
	}
	if state, err := reused.Status(ctx); err != nil || state.Quota.MaxObjects != 10000 {
		t.Fatalf("restore changed the pool that reused the name: %+v %v", state, err)
	}
	if err := reused.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPoolPolicies(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
			defer cancel()
			opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3))}
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, client := harness.NewServiceCluster(t, opts...)
			for _, name := range []string{"tc-policy", "tc-unaffected"} {
				if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: name, Application: "rados", Replicas: 2, MinSize: 1}); err != nil {
					t.Fatal(err)
				}
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			probe := func(phase string) {
				t.Helper()
				harness.ExecCommand(t, ctx, client, "python3", "-c", `import subprocess,sys
subprocess.run([sys.executable,"-c",sys.argv[1],sys.argv[2]],timeout=20,check=True)`, poolPolicyProbe, phase)
			}
			probe("seed")
			initial, err := harness.PoolHandle(t, ctx, cluster, "tc-policy").Status(ctx)
			if err != nil || initial.ID <= 0 {
				t.Fatalf("positive native policy pool ID unavailable: %+v error=%v", initial, err)
			}
			other, err := harness.PoolHandle(t, ctx, cluster, "tc-unaffected").Status(ctx)
			if err != nil || other.ID <= 0 || other.ID == initial.ID {
				t.Fatalf("native pool identities are not distinct: policy=%d other=%+v error=%v", initial.ID, other, err)
			}
			var osdMap struct {
				Pools []struct {
					ID   int64  `json:"pool"`
					Name string `json:"pool_name"`
				} `json:"pools"`
			}
			data, err := cluster.Ceph(ctx, "osd", "dump", "--format", "json")
			if err != nil || json.Unmarshal(data, &osdMap) != nil {
				t.Fatal("independent native pool identity unavailable", err)
			}
			for _, state := range []ceph.PoolState{initial, other} {
				found := false
				for _, native := range osdMap.Pools {
					if native.Name == state.Name && native.ID == state.ID {
						found = true
					}
				}
				if !found {
					t.Fatalf("pool ID differs from authoritative OSD map: %+v", state)
				}
			}
			t.Logf("native policy pool ID=%d; unrelated pool ID=%d", initial.ID, other.ID)
			policy := harness.PoolHandle(t, ctx, cluster, "tc-policy")
			quota, err := policy.OverrideQuota(ctx, ceph.PoolQuota{MaxObjects: 10000})
			if err != nil {
				t.Fatal(err)
			}
			if current, err := policy.Status(ctx); err != nil || current.Quota.MaxObjects != 10000 {
				t.Fatalf("quota override: %+v %v", current, err)
			}
			if other, err := policy.OverrideQuota(ctx, ceph.PoolQuota{}); other != nil || err == nil {
				t.Fatal("accepted overlapping quota")
			}
			if err := quota.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			if current, err := policy.Status(ctx); err != nil || current.Quota != initial.Quota {
				t.Fatalf("quota restore: %+v %v", current, err)
			}
			checkSettledPoolOverrides(t, ctx, cluster, policy)
			checkRemovedPoolOverride(t, ctx, cluster)
			checkReplication := func(size, minSize int) {
				t.Helper()
				if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
				state, err := harness.PoolHandle(t, ctx, cluster, "tc-policy").Status(ctx)
				if err != nil || state.ID != initial.ID || state.Size != size || state.MinSize != minSize || state.PGNum != initial.PGNum || state.CRUSHRuleID != initial.CRUSHRuleID || state.Quota != initial.Quota {
					t.Fatalf("policy mutation changed identity/layout: %+v %v", state, err)
				}

				t.Logf("pool %d size=%d min_size=%d rule=%d", state.ID, state.Size, state.MinSize, state.CRUSHRuleID)
				probe("verify")
			}
			for _, size := range []struct{ size, min int }{{3, 2}, {2, 2}, {2, 1}} {
				if err := harness.PoolHandle(t, ctx, cluster, "tc-policy").SetReplication(ctx, size.size, size.min); err != nil {
					t.Fatal(err)
				}
				checkReplication(size.size, size.min)
			}
			replication, err := policy.OverrideReplication(ctx, 3, 2)
			if replication != nil {
				t.Cleanup(func() { restorePoolPolicy(t, replication) })
			}
			if err != nil {
				t.Fatal(err)
			}
			checkReplication(3, 2)
			if err := replication.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			checkReplication(initial.Size, initial.MinSize)
			// A completed native placement edit must override cached fixture
			// placement when deciding whether a new replica count is feasible.
			osdID := clusteraccess.OSDs(t, cluster)[2].ID
			osdName := fmt.Sprintf("osd.%d", osdID)
			// CRUSH dump exposes the exact 16.16 item weight. Tree output's
			// rounded crush_weight is unsuitable for an exact restoration; a
			// 1 GiB fixture OSD has a much smaller weight than one TiB.
			nativeWeight := func() uint32 {
				t.Helper()
				data, err := cluster.Ceph(ctx, "osd", "crush", "dump", "--format", "json")
				if err != nil {
					t.Fatal("read native CRUSH weight", err)
				}
				var dump struct {
					Buckets []struct {
						Items []struct {
							ID     int     `json:"id"`
							Weight *uint32 `json:"weight"`
						} `json:"items"`
					} `json:"buckets"`
				}
				if err := json.Unmarshal(data, &dump); err != nil {
					t.Fatal("decode native CRUSH weight", err)
				}
				var weight *uint32
				for _, bucket := range dump.Buckets {
					for _, item := range bucket.Items {
						if item.ID != osdID {
							continue
						}
						if item.Weight == nil || (weight != nil && *weight != *item.Weight) {
							t.Fatalf("missing or inconsistent native CRUSH weight for %s", osdName)
						}
						weight = item.Weight
					}
				}
				if weight == nil {
					t.Fatalf("native CRUSH item %s is missing", osdName)
				}
				return *weight
			}
			originalWeight := nativeWeight()
			if originalWeight == 0 {
				t.Fatalf("native CRUSH item %s has no initial weight", osdName)
			}
			restoreWeight := strconv.FormatFloat(float64(originalWeight)/(1<<16), 'f', -1, 64)
			t.Logf("native %s CRUSH weight=%d/65536 (%s); restore exact original after zero-weight fault", osdName, originalWeight, restoreWeight)
			harness.CephCommand(t, ctx, cluster, "osd", "crush", "reweight", osdName, "0")
			if weight := nativeWeight(); weight != 0 {
				t.Fatalf("zero-weight native fault was not applied: %s weight=%d", osdName, weight)
			}
			if err := harness.PoolHandle(t, ctx, cluster, "tc-policy").SetReplication(ctx, 3, 2); err == nil {
				t.Fatal("zero-weight native placement accepted three replicas")
			}
			unchanged, err := harness.PoolHandle(t, ctx, cluster, "tc-policy").Status(ctx)
			if err != nil || unchanged.ID != initial.ID || unchanged.Size != 2 || unchanged.MinSize != 1 {
				t.Fatalf("rejected replication still changed policy: %+v %v", unchanged, err)
			}
			harness.CephCommand(t, ctx, cluster, "osd", "crush", "reweight", osdName, restoreWeight)
			if weight := nativeWeight(); weight != originalWeight {
				t.Fatalf("native CRUSH restoration differs: %s before=%d after=%d", osdName, originalWeight, weight)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			if err := harness.PoolHandle(t, ctx, cluster, "tc-policy").SetQuota(ctx, ceph.PoolQuota{MaxBytes: 1, MaxObjects: 1}); err != nil {
				t.Fatal(err)
			}
			waitFull := func(full bool) {
				t.Helper()
				deadline := time.Now().Add(90 * time.Second)
				for {
					state, err := harness.PoolHandle(t, ctx, cluster, "tc-policy").Status(ctx)
					if err != nil || state.ID != initial.ID {
						t.Fatalf("pool identity changed while observing quota: %+v error=%v", state, err)
					}
					if slices.Contains(strings.Split(state.Flags, ","), "full") == full {
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("pool full=%v not observed: %+v", full, state)
					}
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(time.Second):
					}
				}
			}
			waitFull(true)
			state, err := harness.PoolHandle(t, ctx, cluster, "tc-policy").Status(ctx)
			if err != nil || state.ID != initial.ID || state.Quota.MaxBytes != 1 || state.Quota.MaxObjects != 1 {
				t.Fatalf("quota not native: %+v %v", state, err)
			}
			probe("full")
			if err := harness.PoolHandle(t, ctx, cluster, "tc-policy").SetQuota(ctx, ceph.PoolQuota{}); err != nil {
				t.Fatal(err)
			}
			waitFull(false)
			probe("resumed")
			final, err := harness.PoolHandle(t, ctx, cluster, "tc-policy").Status(ctx)
			if err != nil || final.ID != initial.ID || final.Quota != (ceph.PoolQuota{}) || final.Size != 2 || final.MinSize != 1 {
				t.Fatalf("restored quota changed native pool identity/policy: %+v error=%v", final, err)
			}
			state, err = harness.PoolHandle(t, ctx, cluster, "tc-unaffected").Status(ctx)
			if err != nil || state != other {
				t.Fatalf("unrelated policy changed: %+v %v", state, err)
			}
			pools, err := harness.ObserveCluster(cluster).Pools(ctx)
			if err != nil || len(pools) < 2 {
				t.Fatal("pool listing unavailable", err)
			}
			t.Logf("native RADOS: replicas 2→3→2 and quota denial/recovery retain positive native pool ID %d→%d and unrelated pool ID=%d; bytes/CRUSH preserved; zero-weight placement refused; quota restored", initial.ID, final.ID, other.ID)
		})
	}
}
