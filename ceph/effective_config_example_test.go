package ceph_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// A central setting can be shadowed by a local override. Check the running
// OSD directly and disclose only the option the test needs.
func ExampleOSDContainer_EffectiveConfig() {
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.6")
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
	sample, err := osds[0].EffectiveConfig(ctx, "debug_osd")
	if err != nil {
		panic(err)
	}
	fmt.Println(sample.Daemon, sample.ContainerID, sample.StartedAt, sample.Name, sample.Value())
}
