package integration_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A replica that missed writes catches up by log recovery and then by backfill
// from a primary of the other release, in both directions, with the judgment of
// TestOSDRecoveryAndBackfillReceipts. The MONs and the MGR run the newer
// release. The upgrade is not finished: require-osd-release stays at the older.
func TestOSDMixedReleaseRecoveryAndBackfill(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	t.Run("older-primary", func(t *testing.T) { testMixedRecovery(t, older, newer, false) })
	t.Run("newer-primary", func(t *testing.T) { testMixedRecovery(t, older, newer, true) })
}

func testMixedRecovery(t *testing.T, older, newer harness.PairRelease, newerPrimary bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	m := startMixedOSDCluster(t, ctx, older, newer)
	primary, replica := m.addOSD(t, ctx, older), m.addOSD(t, ctx, newer)
	if newerPrimary {
		primary, replica = replica, primary
	}
	m.check(t, ctx)
	// The pool has both OSDs in its PG. An affinity of 0 leaves the other one
	// as the primary.
	harness.MustCeph(t, ctx, m.cluster, "osd", "primary-affinity", strconv.Itoa(replica.ID), "0")
	gotPrimary, gotReplica := recoverAndBackfillOSD(t, ctx, m.cluster, m.client, false)
	if gotPrimary != primary.ID || gotReplica != replica.ID {
		t.Fatalf("osd.%d recovered osd.%d, want osd.%d of %s and osd.%d of %s", gotPrimary, gotReplica, primary.ID, primary.Image(), replica.ID, replica.Image())
	}
	m.check(t, ctx)
}
