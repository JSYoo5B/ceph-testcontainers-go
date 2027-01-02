package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Two OSDs of the older release report the lost heartbeats of a newer one, with
// the judgment of TestOSDHeartbeatFailure. The upgrade is not finished:
// require-osd-release stays at the older release.
func TestOSDMixedReleaseHeartbeatFailure(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	m := startMixedOSDCluster(t, ctx, older, newer, ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()))
	// The fault hits the last OSD.
	for _, release := range []harness.PairRelease{older, older, newer} {
		m.addOSD(t, ctx, release)
	}
	m.check(t, ctx)
	failOSDHeartbeat(t, ctx, m.cluster, m.client)
	m.check(t, ctx)
}

// An OSD stops while it is backfilled in place of a stopped OSD of the other
// release, with the judgment of TestOSDSecondFaultDuringBackfill. The upgrade is
// not finished: require-osd-release stays at the older release.
func TestOSDMixedReleaseSecondFault(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	ctx, cancel := context.WithTimeout(t.Context(), 22*time.Minute)
	defer cancel()
	m := startMixedOSDCluster(t, ctx, older, newer)
	first, second := interruptBackfill(t, ctx, m.cluster, m.client, false,
		[4]ceph.OSDOptions{osdOptions(older), osdOptions(newer), osdOptions(older), osdOptions(newer)})
	if first.Image() == second.Image() {
		t.Fatalf("osd.%d and osd.%d both run %s", first.ID, second.ID, first.Image())
	}
	t.Logf("first fault osd.%d of %s, second fault osd.%d of %s", first.ID, first.Image(), second.ID, second.Image())
	m.check(t, ctx)
}
