//go:build all || (integration && (!ci || (ci_recovery && (!ci_batch || ci_batch_container_pause))))

//ci: timeout=25m job-timeout=35 representative=recovery image-roles=essential,client,cephfs

package integration_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// A paused OSD keeps its process and sockets but answers nothing. With nodown
// it stays in the map, so clients wait for their own timeouts, and the live
// OSD reports slow operations for the writes it leads and cannot replicate.
// Without nodown its peer marks it down and degraded I/O resumes. Both phases
// end with the same OSD rejoining.
func TestPausedOSDFaults(t *testing.T) {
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
			fsid := strings.TrimSpace(string(harness.MustCeph(t, ctx, cluster, "fsid")))
			// Two OSDs leave one peer to report the other down, and a short
			// complaint time makes the slow-op report observable within a phase.
			for _, setting := range []ceph.ConfigSetting{
				{Section: "mon", Name: "mon_osd_min_down_reporters", Value: "1"},
				{Section: "osd", Name: "osd_op_complaint_time", Value: "2"},
			} {
				if _, err := override.SetConfig(ctx, cluster, setting); err != nil {
					t.Fatal("prepare", setting.Name, err)
				}
			}
			for range 2 {
				if _, err := cluster.AddOSD(ctx); err != nil {
					t.Fatal("add OSD", err)
				}
			}
			const poolName = "tc-pause"
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: poolName, Application: "rados", Replicas: 2, MinSize: 1}); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			probe := func(t *testing.T, phase string, objects ...string) {
				t.Helper()
				args := append([]string{"python3", "-c", pausedOSDRADOSProbe, poolName, phase}, objects...)
				t.Logf("CONTAINER_PAUSE_CLIENT %s", harness.ExecOutput(t, ctx, client, args...))
			}
			probe(t, "seed")
			target := clusteraccess.OSDs(t, cluster)[1]
			if target == nil || target.Container == nil {
				t.Fatal("second owned OSD unavailable")
			}
			live := clusteraccess.OSDs(t, cluster)[0].ID
			if pause, err := fault.Pause(ctx, cluster, clusteraccess.ControlContainer(t, cluster)); err == nil || pause != nil {
				t.Fatal("control CLI container was paused")
			}

			t.Run("frozen_up", func(t *testing.T) {
				blocked := pausedOSDBlockedObjects(t, ctx, cluster, poolName, live, target.ID)
				hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoDown, true)
				t.Cleanup(func() { restoreFlag(t, hold) })
				if err != nil {
					t.Fatal("hold nodown", err)
				}
				pause, err := fault.Pause(ctx, cluster, target.Container)
				if pause != nil {
					t.Cleanup(func() { resumePause(t, pause) })
				}
				if err != nil {
					t.Fatal("pause OSD", err)
				}
				started := time.Now()
				if again, err := fault.Pause(ctx, cluster, target.Container); err == nil || again != pause {
					t.Fatal("overlapping pause was admitted", err)
				}
				probe(t, "blocked", blocked...)
				waitHealthCode(t, ctx, cluster, fsid, "SLOW_OPS", true)
				// Allow for heartbeat grace and the MON reporting interval.
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(40*time.Second - time.Since(started)):
				}
				status, err := harness.ObserveCluster(cluster).Status(ctx)
				if err != nil || status.OSDMap.NumUpOSDs != 2 {
					t.Fatalf("nodown did not keep the frozen OSD up: %+v %v", status.OSDMap, err)
				}
				if err := pause.Resume(ctx); err != nil {
					t.Fatal("resume OSD", err)
				}
				if err := pause.Resume(ctx); err != nil {
					t.Fatal("repeat resume", err)
				}
				if err := hold.Restore(ctx); err != nil {
					t.Fatal("restore nodown", err)
				}
				if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
				probe(t, "thawed")
				waitHealthCode(t, ctx, cluster, fsid, "SLOW_OPS", false)
			})

			t.Run("frozen_down", func(t *testing.T) {
				pause, err := fault.Pause(ctx, cluster, target.Container)
				if pause != nil {
					t.Cleanup(func() { resumePause(t, pause) })
				}
				if err != nil {
					t.Fatal("pause OSD", err)
				}
				// The heartbeat grace passes before the peer reports the OSD.
				waitOSDsUp(t, ctx, cluster, 1)
				probe(t, "degraded")
				if err := pause.Resume(ctx); err != nil {
					t.Fatal("resume OSD", err)
				}
				waitOSDsUp(t, ctx, cluster, 2)
				if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
				probe(t, "rejoined")
			})
		})
	}
}

// pausedOSDBlockedObjects returns names for the blocked writes: two led by the
// live OSD, which holds them waiting for the frozen replica and so reports
// SLOW_OPS, and two led by the frozen OSD, which no live OSD ever receives.
// Placement follows from the name, so it is read before any write.
func pausedOSDBlockedObjects(t *testing.T, ctx context.Context, cluster *ceph.Container, pool string, live, frozen int) []string {
	t.Helper()
	var liveLed, frozenLed []string
	for i := 0; i < 64 && (len(liveLed) < 2 || len(frozenLed) < 2); i++ {
		name := fmt.Sprintf("blocked-%d", i)
		out, err := cluster.Ceph(ctx, "osd", "map", pool, name, "--format", "json")
		if err != nil {
			t.Fatal("osd map", name, err)
		}
		mapping, err := parseHeldMapping(out, pool, name)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(mapping.Acting, live) || !slices.Contains(mapping.Acting, frozen) {
			t.Fatalf("%s acting %v lacks osd.%d or osd.%d", name, mapping.Acting, live, frozen)
		}
		t.Logf("CONTAINER_PAUSE placement object=%s pg=%s acting=%v primary=%d", name, mapping.PGID, mapping.Acting, mapping.ActingPrimary)
		switch {
		case mapping.ActingPrimary == live && len(liveLed) < 2:
			liveLed = append(liveLed, name)
		case mapping.ActingPrimary == frozen && len(frozenLed) < 2:
			frozenLed = append(frozenLed, name)
		}
	}
	if len(liveLed) < 2 || len(frozenLed) < 2 {
		t.Fatalf("no two names led by each of osd.%d and osd.%d", live, frozen)
	}
	return append(liveLed, frozenLed...)
}

func restoreFlag(t *testing.T, hold *override.OSDFlagHandle) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := hold.Restore(ctx); err != nil {
		t.Errorf("restore OSD flag: %v", err)
	}
}

func resumePause(t *testing.T, pause *fault.PauseLease) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := pause.Resume(ctx); err != nil {
		t.Errorf("resume paused container: %v", err)
	}
}

func waitOSDsUp(t *testing.T, ctx context.Context, cluster *ceph.Container, up int) {
	t.Helper()
	phaseCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	started := time.Now()
	for {
		status, err := harness.ObserveCluster(cluster).Status(phaseCtx)
		if err == nil && status.OSDMap.NumUpOSDs == up {
			t.Logf("CONTAINER_PAUSE up_osds=%d after=%s", up, time.Since(started).Round(time.Second))
			return
		}
		select {
		case <-phaseCtx.Done():
			t.Fatalf("%d up OSDs not observed: %v %v", up, err, phaseCtx.Err())
		case <-time.After(time.Second):
		}
	}
}

// blocked: every PG includes the frozen OSD, so each named write must end with
// the client's own ETIMEDOUT. Other phases must complete and preserve all data.
const pausedOSDRADOSProbe = `import rados,sys,json,hashlib,time
pool,phase=sys.argv[1:3]; blocked=sys.argv[3:]
timeout='5' if phase=='blocked' else '120'
client=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':timeout,'rados_mon_op_timeout':'30'})
client.connect(); io=client.open_ioctx(pool)
def payload(name): return hashlib.sha256(name.encode()).digest()*1024
names=['retained-%02d'%i for i in range(8)]
try:
    if phase=='seed':
        for name in names: io.write_full(name,payload(name))
        print(json.dumps({'phase':phase,'written':len(names)})); sys.exit(0)
    if phase=='blocked':
        timed_out=0; started=time.time()
        assert len(blocked)==4,blocked
        for name in blocked:
            try: io.write_full(name,payload(name))
            except rados.Error as error:
                assert error.errno==110,repr(error); timed_out+=1
            else: raise AssertionError('write to a frozen replica completed')
        print(json.dumps({'phase':phase,'timed_out':timed_out,'errno':110,'seconds':round(time.time()-started,1)})); sys.exit(0)
    name=phase+'-write'; started=time.time()
    io.write_full(name,payload(name)); assert io.read(name,len(payload(name))+1,0)==payload(name)
    for retained in names: assert io.read(retained,len(payload(retained))+1,0)==payload(retained),retained
    print(json.dumps({'phase':phase,'write_seconds':round(time.time()-started,1),'verified':len(names)+1}))
finally:
    io.close(); client.shutdown()
`
