package rbd_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// TestMultiClusterRBDJournalTimingProfile starts a mirror with the profile on
// the release under test and reads the value its daemon uses.
// TestRBDJournalTimingProfile also replays data and checks the cleanup.
func TestMultiClusterRBDJournalTimingProfile(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	harness.NeedsTimingProfile(t, ctx, qualified.JournalPolling, "CEPH_TEST_RBD_AUX_IMAGE", "rbd-mirror")
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	const pool = "journal-profile"
	harness.RBDMultiClusterPool(t, ctx, source, sourceClient, pool)
	harness.RBDMultiClusterPool(t, ctx, destination, destinationClient, pool)
	link, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux), rbdmirror.WithConfig(rbdmirror.Config{
		Source: source, Destination: destination, Pool: pool, Mode: rbdmirror.ModeJournal,
		Timing: rbdmirror.TimingProfile{JournalPolling: true},
	}))
	if link != nil {
		cleanupRBDMirror(t, link, 2*time.Minute)
	}
	if err != nil {
		t.Fatal(err)
	}
	rbdJournalTimingEffective(t, ctx, link.Daemons()[0].Container, "/tmp/rbd-mirror.asok", 1)
}
