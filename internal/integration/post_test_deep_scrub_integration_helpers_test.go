//go:build all || integration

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
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// deepScrubPool deep-scrubs every PG of one pool in turn and returns an error
// that names each inconsistent object. It repairs nothing.
func deepScrubPool(ctx context.Context, cluster *ceph.Container, name string) error {
	pool, err := cluster.Pool(ctx, name)
	if err != nil {
		return err
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		return err
	}
	snapshot, err := pool.PGs(ctx)
	if err != nil {
		return err
	}
	if !snapshot.PGReady || len(snapshot.PGs) == 0 ||
		len(snapshot.PGs) != snapshot.PoolBefore.PGNum || len(snapshot.PGs) != snapshot.PoolAfter.PGNum {
		return fmt.Errorf("pool %s: no complete PG report", name)
	}
	for _, pg := range snapshot.PGs {
		if pg.StatsInvalid || !strings.HasPrefix(pg.State, "active+clean") {
			return fmt.Errorf("PG %s is %s: restore faults and wait for a clean pool first", pg.PGID, pg.State)
		}
	}
	var found []error
	for _, pg := range snapshot.PGs {
		start := time.Now()
		if err := cluster.DeepScrubPG(ctx, pg.PGID); err != nil {
			return errors.Join(append(found, fmt.Errorf("deep scrub PG %s: %w", pg.PGID, err))...)
		}
		fmt.Printf("deep scrub PG %s took %s\n", pg.PGID, time.Since(start))
		objects, err := observer.PGInconsistencies(ctx, pg.PGID)
		if err != nil {
			return errors.Join(append(found, fmt.Errorf("read inconsistencies of PG %s: %w", pg.PGID, err))...)
		}
		for _, object := range objects {
			found = append(found, fmt.Errorf("PG %s object %q namespace %q: object errors %v, shard errors %v, shards %+v",
				pg.PGID, object.Name, object.Namespace, object.Errors, object.UnionShardErrors, object.Shards))
		}
	}
	return errors.Join(found...)
}

func testPostTestDeepScrub(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2).WithPoolDefaults(2, 1)))...)
	recorder := &finalizationRecorder{TB: t}
	var final *finalize.Finalization
	if cluster != nil {
		var registerErr error
		final, registerErr = finalize.TerminateOnCleanup(recorder, cluster, finalize.Config{CheckTimeout: 5 * time.Minute})
		if registerErr != nil {
			_ = cluster.Terminate(context.WithoutCancel(ctx))
			t.Fatal(registerErr)
		}
		t.Cleanup(recorder.finalize)
	}
	if err != nil {
		t.Fatal(err)
	}
	client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(), ceph.WithIdleEntrypoint())
	final.Cleanup("client", func(ctx context.Context) error {
		if client == nil {
			return nil
		}
		return client.Terminate(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"scrub-intact", "scrub-damaged"} {
		if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: name, Application: "rados", PGNum: 4, Replicas: 2, MinSize: 1}); err != nil {
			t.Fatal(err)
		}
		harness.ExecOutput(t, ctx, client, "python3", "-c", scrubRADOSProbe, name, "seed")
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	t.Run("requested-scrub", func(t *testing.T) {
		pool, err := cluster.Pool(ctx, "scrub-intact")
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := pool.PGs(ctx)
		if err != nil || !snapshot.PGReady || len(snapshot.PGs) != 4 {
			t.Fatalf("intact PGs: %+v: %v", snapshot, err)
		}
		pg := snapshot.PGs[0].PGID
		for _, flag := range []ceph.OSDFlag{ceph.OSDFlagNoScrub, ceph.OSDFlagNoDeepScrub} {
			handle, err := override.SetOSDFlag(ctx, cluster, flag, true)
			t.Cleanup(func() {
				restore, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := handle.Restore(restore); err != nil {
					t.Errorf("restore %s: %v", flag, err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		bounded, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		start := time.Now()
		if err := cluster.DeepScrubPG(bounded, pg); err != nil {
			t.Fatal(err)
		}
		t.Logf("PG %s with both flags took %s", pg, time.Since(start))
		expired, stop := context.WithTimeout(ctx, 0)
		defer stop()
		if err := cluster.DeepScrubPG(expired, pg); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired scrub: %v", err)
		}
	})
	if t.Failed() {
		return
	}
	var mapping struct {
		PGID          ceph.PGID `json:"pgid"`
		Acting        []int     `json:"acting"`
		ActingPrimary int       `json:"acting_primary"`
	}
	if err := json.Unmarshal(harness.MustCeph(t, ctx, cluster, "osd", "map", "scrub-damaged", "victim", "--format", "json"), &mapping); err != nil || len(mapping.Acting) != 2 {
		t.Fatalf("map victim: %+v: %v", mapping, err)
	}
	replica := mapping.Acting[0]
	if replica == mapping.ActingPrimary {
		replica = mapping.Acting[1]
	}
	if err := fault.InjectObjectDataError(ctx, cluster, "scrub-damaged", "victim", replica); err != nil {
		t.Fatal(err)
	}

	intact := false
	final.Check("deep scrub scrub-intact", func(ctx context.Context) error {
		err := deepScrubPool(ctx, cluster, "scrub-intact")
		intact = err == nil
		return err
	})
	final.Check("deep scrub scrub-damaged", func(ctx context.Context) error { return deepScrubPool(ctx, cluster, "scrub-damaged") })
	// The cluster is gone after finalize, so the last check proves that the
	// recipe left the damage in place.
	unrepaired := false
	final.Check("damage is still there", func(ctx context.Context) error {
		if err := cluster.DeepScrubPG(ctx, mapping.PGID); err != nil {
			return err
		}
		objects, err := harness.ObserveCluster(cluster).PGInconsistencies(ctx, mapping.PGID)
		if err != nil {
			return err
		}
		if len(objects) != 1 || objects[0].Name != "victim" || !slices.Equal(objects[0].UnionShardErrors, []string{"read_error"}) {
			return fmt.Errorf("objects after the recipe: %+v", objects)
		}
		unrepaired = true
		return nil
	})
	recorder.finalize()

	failures := recorder.failures()
	if len(failures) != 1 || !strings.Contains(failures[0], "check deep scrub scrub-damaged:") {
		t.Fatalf("finalization failures: %q", failures)
	}
	for _, want := range []string{mapping.PGID.String(), `"victim"`, "read_error"} {
		if !strings.Contains(failures[0], want) {
			t.Errorf("the failure does not name %s: %s", want, failures[0])
		}
	}
	if !intact {
		t.Error("the intact pool did not pass")
	}
	if !unrepaired {
		t.Error("the damage was not observed after the recipe")
	}
}
