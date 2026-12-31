package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// A replica that missed writes is brought up to date by log recovery while the
// PG log still covers its last entry, and by backfill once the log is trimmed
// past it; the primary's own report tells the two apart.
func TestOSDRecoveryAndBackfillReceipts(t *testing.T) {
	testgate.Docker(t)
	t.Run("replicated", func(t *testing.T) { testOSDRecoveryAndBackfill(t, false) })
	t.Run("erasure", func(t *testing.T) { testOSDRecoveryAndBackfill(t, true) })
}

// Two single-replica OSD classes make every relocation observable: a PG is
// either on the fast OSD or on the slow one, never already in place.
func TestPoolPGRelocation(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			image, opts := harness.IntegrationImages(t)
			opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithBlockSize(512<<20)))
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, client := harness.NewServiceClusterWithOptions(t, image, opts...)
			for _, setting := range recoveryCapacitySettings(t, ctx, cluster) {
				if _, err := override.SetConfig(ctx, cluster, setting); err != nil {
					t.Fatal(err)
				}
			}
			fast, err := cluster.AddOSD(ctx, ceph.OSDOptions{}.WithPlacement(ceph.OSDConfig{DeviceClass: "fast"}))
			if err != nil {
				t.Fatal("add fast OSD", err)
			}
			slow, err := cluster.AddOSD(ctx, ceph.OSDOptions{}.WithPlacement(ceph.OSDConfig{DeviceClass: "slow"}))
			if err != nil {
				t.Fatal("add slow OSD", err)
			}
			const poolName = "tc-relocation"
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: poolName, Application: "rados", Replicas: 1, MinSize: 1, DeviceClass: "fast"}); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			original, err := harness.PoolHandle(t, ctx, cluster, poolName).Status(ctx)
			if err != nil || original.ID <= 0 || original.PGNum != 8 {
				t.Fatal("native pool identity unavailable", original, err)
			}
			// The identity comes from before every resize.
			initial, err := harness.PoolHandle(t, ctx, cluster, poolName).PGs(ctx)
			if err != nil || initial.PoolAfter.ID != original.ID {
				t.Fatal("baseline PGs unavailable", initial.PoolAfter, err)
			}
			resized := func(t *testing.T, phase string, snapshot ceph.PoolPGSnapshot, count int, condition expect.PGResizeCondition) bool {
				t.Helper()
				result, err := expect.PGResize{FSID: initial.FSID, Pool: initial.PoolAfter, PGs: count, Condition: condition}.Evaluate(snapshot)
				if err != nil {
					t.Fatal(phase, err)
				}
				t.Logf("POOL_RESIZE phase=%s %s", phase, result)
				return result.Matched
			}
			// written are the phases whose objects the client wrote and read
			// back. A phase that stopped earlier has none to look for later.
			var written []string
			probe := func(t *testing.T, phase string) {
				t.Helper()
				args := append([]string{"python3", "-c", poolRelocationRADOSProbe, poolName, phase}, written...)
				t.Logf("POOL_RELOCATION_CLIENT %s", relocationExec(t, ctx, client, args...))
				written = append(written, phase)
			}
			// WaitForClean can pass on PG reports made before a rule change, so
			// each phase polls the reported mapping and state it expects.
			waitPGs := func(t *testing.T, phase string, count, osd int, clean bool) {
				t.Helper()
				deadline, stop := context.WithTimeout(ctx, 3*time.Minute)
				defer stop()
				want := expect.PGs{Count: count, Up: []int{osd}, Acting: []int{osd}}
				if clean {
					want.State = "active+clean"
				}
				var last string
				var hold recoveryHold
				for {
					snapshot, err := harness.PoolHandle(t, deadline, cluster, poolName).PGs(deadline)
					if err == nil && snapshot.PoolAfter.ID != original.ID {
						t.Fatalf("%s: pool identity changed to %d", phase, snapshot.PoolAfter.ID)
					}
					// A held phase needs every PG remapped and some still missing
					// objects; a PG without objects has nothing to recover.
					matched := false
					if err == nil {
						placed, evalErr := want.Evaluate(snapshot)
						if evalErr != nil {
							t.Fatal(phase, evalErr)
						}
						matched, last = placed.Matched, placed.String()
					}
					if !clean {
						missing := int64(0)
						if matched {
							missing = heldObjects(snapshot.PGs)
						}
						if held := hold.observe(time.Now(), missing); matched && !held {
							matched, last = false, fmt.Sprintf("recovery is not held: %d objects missing in %v", missing, pgStates(snapshot.PGs))
						}
					}
					if matched {
						t.Logf("POOL_RELOCATION phase=%s pool_id=%d pgs=%d osd=%d epoch=%d→%d states=%v", phase, original.ID, count, osd, snapshot.OSDMapEpochBefore, snapshot.OSDMapEpochAfter, pgStates(snapshot.PGs))
						if !resized(t, phase, snapshot, count, expect.PGResizeConverged) {
							t.Fatalf("%s: the reported PGs are not the converged set of %d", phase, count)
						}
						checkNativeResize(t, ctx, cluster, initial.PoolAfter, count)
						return
					}
					if err != nil {
						last = err.Error()
					}
					select {
					case <-deadline.Done():
						t.Fatalf("%s: want %d PGs on OSD %d clean=%v; last %s", phase, count, osd, clean, last)
					case <-time.After(time.Second):
					}
				}
			}
			resize := func(t *testing.T, phase string, count int, osd int) {
				t.Helper()
				if err := harness.PoolHandle(t, ctx, cluster, poolName).SetPGCount(ctx, count); err != nil {
					t.Fatal("set PG count", err)
				}
				// Convergence is only logged here: the request is recorded, but
				// Ceph splits and merges at its own pace.
				accepted, err := harness.PoolHandle(t, ctx, cluster, poolName).PGs(ctx)
				if err != nil {
					t.Fatal("PGs after the request", err)
				}
				if !resized(t, phase+"-accepted", accepted, count, expect.PGResizeRecorded) {
					t.Fatalf("%s: the accepted PG count is not recorded", phase)
				}
				resized(t, phase+"-accepted", accepted, count, expect.PGResizeConverged)
				requested, err := harness.PoolHandle(t, ctx, cluster, poolName).Status(ctx)
				if err != nil || requested.ID != original.ID || requested.PGNumTarget != count || requested.PGPlacementNumTarget != count {
					t.Fatalf("native PG targets not recorded: %+v %v", requested, err)
				}
				if err := harness.PoolHandle(t, ctx, cluster, poolName).WaitForPGCount(ctx, count); err != nil {
					t.Fatal("wait for PG count", err)
				}
				if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
				waitPGs(t, phase, count, osd, true)
				probe(t, phase)
			}
			probe(t, "seed")
			waitPGs(t, "seed", 8, fast.ID, true)

			t.Run("split", func(t *testing.T) { resize(t, "split", 16, fast.ID) })

			t.Run("held_relocation", func(t *testing.T) {
				// Small PG logs make Ceph recover the moved objects through the
				// log instead of backfill, so norecover must be held as well.
				var holds []*override.OSDFlagHandle
				t.Cleanup(func() {
					restoreCtx, restoreCancel := context.WithTimeout(context.Background(), time.Minute)
					defer restoreCancel()
					for _, hold := range holds {
						if err := hold.Restore(restoreCtx); err != nil {
							t.Errorf("restore recovery flag: %v", err)
						}
					}
				})
				for _, flag := range []ceph.OSDFlag{ceph.OSDFlagNoBackfill, ceph.OSDFlagNoRecover} {
					hold, err := override.SetOSDFlag(ctx, cluster, flag, true)
					holds = append(holds, hold)
					if err != nil {
						t.Fatal("hold", flag, err)
					}
				}
				if err := harness.PoolHandle(t, ctx, cluster, poolName).SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "slow"}); err != nil {
					t.Fatal("move pool to slow class", err)
				}
				moved, err := harness.PoolHandle(t, ctx, cluster, poolName).Status(ctx)
				if err != nil || moved.ID != original.ID || moved.CRUSHRuleID == original.CRUSHRuleID || moved.Size != 1 {
					t.Fatalf("pool rule was not replaced in place: %+v %v", moved, err)
				}
				// The slow OSD becomes primary while the objects remain on the
				// fast OSD; client reads recover each object on demand.
				waitPGs(t, "held", 16, slow.ID, false)
				probe(t, "held")
				for _, hold := range holds {
					if err := hold.Restore(ctx); err != nil {
						t.Fatal("release recovery", err)
					}
				}
				if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
				waitPGs(t, "relocated", 16, slow.ID, true)
				probe(t, "relocated")
			})

			t.Run("merge", func(t *testing.T) { resize(t, "merge", 8, slow.ID) })

			t.Run("return", func(t *testing.T) {
				if err := harness.PoolHandle(t, ctx, cluster, poolName).SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "fast"}); err != nil {
					t.Fatal("return pool to fast class", err)
				}
				returned, err := harness.PoolHandle(t, ctx, cluster, poolName).Status(ctx)
				if err != nil || returned.ID != original.ID || returned.CRUSHRuleID != original.CRUSHRuleID {
					t.Fatalf("original CreatePool rule was not reused: %+v %v", returned, err)
				}
				if err := harness.PoolHandle(t, ctx, cluster, poolName).SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "fast"}); err != nil {
					t.Fatal("repeat matching placement", err)
				}
				waitPGs(t, "returned", 8, fast.ID, true)
				probe(t, "returned")
				final, err := harness.PoolHandle(t, ctx, cluster, poolName).Status(ctx)
				if err != nil || final.ID != original.ID || final.Size != original.Size || final.MinSize != original.MinSize || final.PGNum != original.PGNum || final.Quota != original.Quota {
					t.Fatalf("relocation changed pool identity/policy: %+v %v", final, err)
				}
			})
			t.Run("overrides", func(t *testing.T) {
				pool := harness.PoolHandle(t, ctx, cluster, poolName)
				check := func(phase string, count, osd int) {
					t.Helper()
					if err := pool.WaitForPGCount(ctx, count); err != nil {
						t.Fatal(phase, err)
					}
					waitPGs(t, phase, count, osd, true)
					state, err := pool.Status(ctx)
					if err != nil || state.ID != original.ID || state.Size != original.Size || state.MinSize != original.MinSize || state.Quota != original.Quota ||
						state.PGNum != count || state.PGPlacementNum != count || state.PGNumTarget != count || state.PGPlacementNumTarget != count ||
						(state.CRUSHRuleID == original.CRUSHRuleID) != (osd == fast.ID) {
						t.Fatalf("%s: unexpected pool policy %+v (original %+v): %v", phase, state, original, err)
					}
					t.Logf("%s pool=%d rule=%d PGs=%d", phase, state.ID, state.CRUSHRuleID, state.PGNum)
					probe(t, phase)
				}
				check("baseline", original.PGNum, fast.ID)
				count, err := pool.OverridePGCount(ctx, 16)
				if count != nil {
					t.Cleanup(func() { restorePoolPolicy(t, count) })
				}
				if err != nil {
					t.Fatal(err)
				}
				check("expanded", 16, fast.ID)
				placement, err := pool.OverridePlacement(ctx, ceph.PoolPlacement{DeviceClass: "slow"})
				if placement != nil {
					t.Cleanup(func() { restorePoolPolicy(t, placement) })
				}
				if err != nil {
					t.Fatal(err)
				}
				check("moved", 16, slow.ID)
				if err := placement.Restore(ctx); err != nil {
					t.Fatal(err)
				}
				check("rule_restored", 16, fast.ID)
				if err := count.Restore(ctx); err != nil {
					t.Fatal(err)
				}
				check("count_restored", original.PGNum, fast.ID)
			})
		})
	}
}

// checkNativeResize reads the pool's counts and PG IDs with the CLI, apart
// from the Go observation.
func checkNativeResize(t *testing.T, ctx context.Context, cluster *ceph.Container, pool ceph.PoolState, count int) {
	t.Helper()
	read := func(into any, args ...string) {
		t.Helper()
		data, err := cluster.Ceph(ctx, append(args, "--format", "json")...)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, into); err != nil {
			t.Fatal(args, err)
		}
	}
	var dump struct {
		Pools []map[string]any `json:"pools"`
	}
	read(&dump, "osd", "dump")
	index := slices.IndexFunc(dump.Pools, func(p map[string]any) bool { return p["pool"] == float64(pool.ID) && p["pool_name"] == pool.Name })
	if index < 0 {
		t.Fatalf("native map lacks pool %s/%d", pool.Name, pool.ID)
	}
	for _, field := range []string{"pg_num", "pg_num_target", "pg_num_pending", "pg_placement_num", "pg_placement_num_target"} {
		if got := dump.Pools[index][field]; got != float64(count) {
			t.Fatalf("native %s is %v, want %d", field, got, count)
		}
	}
	var reports struct {
		PGs []struct {
			PGID string `json:"pgid"`
		} `json:"pg_stats"`
	}
	read(&reports, "pg", "ls-by-pool", pool.Name)
	seen := map[string]bool{}
	for _, pg := range reports.PGs {
		seen[pg.PGID] = true
	}
	for seed := range count {
		if !seen[fmt.Sprintf("%d.%x", pool.ID, seed)] {
			t.Fatalf("native reports lack PG %d.%x: %v", pool.ID, seed, seen)
		}
	}
	if len(seen) != count || len(reports.PGs) != count {
		t.Fatalf("%d native PG reports, want %d", len(reports.PGs), count)
	}
}

func relocationExec(t *testing.T, ctx context.Context, ctr testcontainers.Container, args ...string) string {
	t.Helper()
	execCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	code, r, err := ctr.Exec(execCtx, args, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("%s exited %d: %s", args[0], code, out)
	}
	return strings.TrimSpace(string(out))
}

// Every phase rereads all earlier objects and adds its own, so any loss or
// corruption during split, held backfill, merge or return is detected. The
// arguments after the phase are the earlier phases whose write succeeded.
const poolRelocationRADOSProbe = `import rados,sys,json,hashlib
pool,phase,*written=sys.argv[1:]
client=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':'20','rados_mon_op_timeout':'20'})
client.connect(); io=client.open_ioctx(pool)
def payload(name): return hashlib.sha256(name.encode()).digest()*2048
try:
    for index in range(24):
        name='%s-%02d'%(phase,index); io.write_full(name,payload(name))
    checked=0
    for earlier in [*written,phase]:
        for index in range(24):
            name='%s-%02d'%(earlier,index)
            assert io.read(name,len(payload(name))+1,0)==payload(name),name
            checked+=1
    print(json.dumps({'phase':phase,'written':24,'verified':checked,'earlier':written}))
finally:
    io.close(); client.shutdown()
`
