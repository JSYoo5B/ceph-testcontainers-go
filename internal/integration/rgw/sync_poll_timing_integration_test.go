package rgw_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// TestMultiClusterRGWPollTimingProfile starts a realm with the profile on the
// release under test and reads the values both gateways use.
// TestRGWStartupPollTimingProfile also replicates objects and checks the cleanup.
func TestMultiClusterRGWPollTimingProfile(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	harness.NeedsTimingProfile(t, ctx, qualified.IncrementalSync, "CEPH_TEST_RGW_IMAGE", "radosgw")
	images := pollTimingSelectedImages(t)
	source, destination := pollTimingPair(t, ctx, images, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	link, err := multisite.Run(ctx, images.gateway, multisite.WithConfig(multisite.Config{
		Source: source, Destination: destination, Timing: multisite.TimingProfile{IncrementalSync: true},
	}))
	if link != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 3*time.Minute)
			defer stop()
			if err := link.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, gateway := range []*rgw.Gateway{link.Source, link.Destination} {
		pollTimingProbePrerequisites(t, ctx, gateway)
		pollTimingStartupEffective(t, ctx, gateway)
	}
}
