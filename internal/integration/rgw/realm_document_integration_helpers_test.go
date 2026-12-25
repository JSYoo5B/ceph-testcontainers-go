//go:build all || (integration && multicluster)

package rgw_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

func testRealmDocument(t *testing.T) {
	const suffix = ".fixture.yaml"
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	data, err := os.ReadFile("../../../config/examples/realm" + suffix)
	if err != nil {
		t.Fatal(err)
	}
	_, gateway, clusters := rgwTopologyClusters(t, ctx, 2, false)
	opt, err := config.DecodeMultisite(data, config.MultisiteBindings{Clusters: map[string]*ceph.Container{"america": clusters[0], "europe": clusters[1]}})
	if err != nil {
		t.Fatal(err)
	}
	f, err := multisite.Run(ctx, gateway, opt)
	rgwTopologyCleanup(t, f)
	if err != nil {
		t.Fatal(err)
	}
	rgwAssertZonegroupPeriod(t, ctx, f, false)
	zones := f.Zones()
	if len(zones) != 2 || zones[0].Name != "a" || zones[0].Zonegroup != "us" || zones[1].Name != "c" || zones[1].Zonegroup != "eu" || f.Source != zones[0].Gateway {
		t.Fatalf("unexpected realm: %+v", zones)
	}
}
