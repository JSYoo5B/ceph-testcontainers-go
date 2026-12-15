package override_test

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

func ExampleSetIndividualOSDFlag() {
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.5")
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		panic(err)
	}
	change, err := override.SetIndividualOSDFlag(ctx, cluster, osds[0].ID, ceph.OSDFlagNoOut)
	defer func() {
		if err := change.Restore(context.Background()); err != nil {
			panic(err)
		}
	}()
	if err != nil {
		panic(err)
	}
	// Stop the selected OSD and exercise the service while the monitor
	// continues to apply normal automatic out policy to other OSDs.
}
