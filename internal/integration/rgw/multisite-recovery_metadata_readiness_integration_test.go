package rgw_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// The target retains its metadata-master link while another data source loses
// its peer bridge. Metadata readiness and selected-source readiness must then
// disagree, and both must recover without changing the period.
func TestMultiClusterRGWMetadataReadinessDuringDataPeerCut(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	_, image, clusters := rgwTopologyClusters(t, ctx, 3, false)
	fixture, err := multisite.Run(ctx, image, multisite.WithTopologyConfig(multisite.TopologyConfig{
		Zonegroup: "us", MetadataMaster: "a",
		Zones: []multisite.ZoneConfig{
			{Name: "a", Cluster: clusters[0]},
			{Name: "b", Cluster: clusters[1]},
			{Name: "c", Cluster: clusters[2]},
		},
	}))
	cleanupThreeZoneTopology(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	zones := fixture.Zones()
	find := func(name string) multisite.Zone {
		t.Helper()
		i := slices.IndexFunc(zones, func(z multisite.Zone) bool { return z.Name == name })
		if i < 0 {
			t.Fatalf("zone %s is missing", name)
		}
		return zones[i]
	}
	master := rgwTopologyS3(t, ctx, find("a"))
	targetZone := find("b")
	target := rgwTopologyS3(t, ctx, targetZone)
	sourceZone := find("c")
	source := rgwTopologyS3(t, ctx, sourceZone)
	const bucket = "/tc-rgw-metadata-scope"
	createMultisiteBucket(t, ctx, fixture, master, bucket, nil)
	target.Request(t, ctx, http.MethodHead, bucket, nil, http.StatusOK)
	source.Request(t, ctx, http.MethodHead, bucket, nil, http.StatusOK)
	before, err := fixture.WaitSyncReady(ctx, "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	t.Log("baseline ready; interrupting only zone c's peer link")
	cut, err := fixture.InterruptZoneLink(ctx, "c")
	if cut != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), time.Minute)
			defer done()
			if err := cut.Restore(cleanup); err != nil {
				t.Errorf("restore data peer: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("data written in the isolated third zone")
	source.Request(t, ctx, http.MethodPut, bucket+"/isolated", payload, http.StatusOK)

	t.Log("checking metadata-only readiness while zone c is isolated")
	metadataCtx, metadataCancel := context.WithTimeout(ctx, 75*time.Second)
	during, err := fixture.WaitSyncReady(metadataCtx, "b")
	metadataCancel()
	if err != nil || !during.Metadata.CaughtUp || during.PeriodID != before.PeriodID || during.RealmEpoch != before.RealmEpoch {
		t.Fatalf("metadata readiness with only the data peer cut: %+v, %v", during, err)
	}
	if len(during.DataSources) != 0 {
		t.Fatalf("metadata-only readiness returned data-source observations: %+v", during.DataSources)
	}
	t.Log("metadata-only readiness remained ready with the third zone isolated")
	watchCtx, watchCancel := context.WithTimeout(ctx, 45*time.Second)
	watch, err := fixture.WatchSync(watchCtx, ceph.WatchConfig{}, "b")
	if err != nil {
		watchCancel()
		t.Fatalf("metadata-only watch with the data peer cut: %v", err)
	}
	select {
	case baseline := <-watch.Events():
		if baseline.Kind != ceph.WatchBaseline || !baseline.Ready || len(baseline.Payload.DataSources) != 0 {
			t.Fatalf("metadata-only watch baseline with data peer cut: %+v", baseline)
		}
	case <-watchCtx.Done():
		t.Fatalf("metadata-only watch baseline: %v", watchCtx.Err())
	}
	if err := watch.Stop(); err != nil {
		t.Fatalf("stop metadata-only watch: %v", err)
	}
	watchCancel()
	target.Request(t, ctx, http.MethodGet, bucket+"/isolated", nil, http.StatusNotFound)
	// Freeze b before reconnecting c. The combined native status command
	// needs c's endpoint to compare logs, while b must not consume the
	// pending write. Its CLI remains up separately from the gateway.
	grace := 5 * time.Second
	if err := targetZone.Gateway.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if err := cut.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	dataCtx, dataCancel := context.WithTimeout(ctx, 15*time.Second)
	isolated, err := fixture.WaitSyncReady(dataCtx, "b", "c")
	dataCancel()
	if !errors.Is(err, context.DeadlineExceeded) || !isolated.Metadata.CaughtUp ||
		isolated.PeriodID != before.PeriodID || isolated.RealmEpoch != before.RealmEpoch ||
		!slices.ContainsFunc(isolated.DataSources, func(s multisite.DataSyncStatus) bool {
			return s.SourceZone == sourceZone.Name && s.SourceZoneID == sourceZone.ID && !s.CaughtUp && s.BehindShards > 0
		}) {
		t.Fatalf("expected current metadata and pending shards from c: %+v, %v", isolated, err)
	}
	t.Logf("selected source lag after the cut: %+v", isolated.DataSources)
	// A fresh metadata write must now put the stopped consumer behind too.
	const fresh = "/tc-rgw-metadata-scope-fresh"
	master.Request(t, ctx, http.MethodPut, fresh, nil, http.StatusOK)
	staleCtx, staleCancel := context.WithTimeout(ctx, 8*time.Second)
	stale, err := fixture.WaitSyncReady(staleCtx, "b")
	staleCancel()
	if !errors.Is(err, context.DeadlineExceeded) || stale.PeriodID != before.PeriodID ||
		stale.Metadata.State != "sync" || stale.Metadata.RealmEpoch != before.RealmEpoch ||
		stale.Metadata.PeriodID != before.PeriodID || stale.Metadata.IncrementalShards != stale.Metadata.Shards ||
		stale.Metadata.Shards == 0 || stale.Metadata.CaughtUp {
		t.Fatalf("metadata-only readiness did not retain the complete behind observation: %+v, %v", stale, err)
	}
	t.Logf("metadata-only readiness reported genuine lag after a new master metadata write: %v", err)
	if err := targetZone.Gateway.Start(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := fixture.WaitSyncReady(ctx, "b", "c")
	if err != nil || !after.Metadata.CaughtUp || after.PeriodID != before.PeriodID || after.RealmEpoch != before.RealmEpoch {
		t.Fatalf("restored source readiness: %+v, %v", after, err)
	}
	target = rgwTopologyS3(t, ctx, targetZone)
	target.Request(t, traceRestartedBucketHEAD(t, ctx), http.MethodHead, fresh, nil, http.StatusOK)
	waitMultisiteObject(t, ctx, target, bucket+"/isolated", http.StatusOK, payload)
	t.Log("metadata-only readiness passed during the third-zone peer cut; selected-source readiness failed, then recovered with byte-exact object replication")
}

// A fresh endpoint can still reuse a pooled connection. Observe the
// original signed HEAD without changing its transport or replaying it.
func traceRestartedBucketHEAD(t *testing.T, ctx context.Context) context.Context {
	var connections, reused, writes, replies atomic.Int32
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			connections.Add(1)
			if info.Reused {
				reused.Add(1)
			}
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				writes.Add(1)
			}
		},
		GotFirstResponseByte: func() { replies.Add(1) },
	}
	started := time.Now().UTC()
	t.Cleanup(func() {
		t.Logf("post-restart bucket HEAD started=%s connections=%d reused=%d writes=%d first_bytes=%d",
			started.Format(time.RFC3339Nano), connections.Load(), reused.Load(), writes.Load(), replies.Load())
	})
	return httptrace.WithClientTrace(ctx, trace)
}
