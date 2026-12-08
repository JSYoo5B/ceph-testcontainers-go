package fault_test

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

func ExampleApplyNetworkProfile() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image)
	if cluster != nil {
		defer func() { _ = cluster.Terminate(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		panic(err)
	}
	lease, err := fault.ApplyNetworkProfile(ctx, cluster, osds[0], fault.NetworkProfile{
		HelperImage: fault.NetemHelperImage, Plane: ceph.PublicNetworkPlane, Delay: 100 * time.Millisecond,
	})
	if lease != nil {
		defer func() { _ = lease.Restore(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	// Run a bounded native workload while the delay is installed.
}

func ExampleInterruptNetwork() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image, ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()))
	if cluster != nil {
		defer func() { _ = cluster.Terminate(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		panic(err)
	}
	cut, err := fault.InterruptNetwork(ctx, cluster, osds[0], ceph.ClusterNetworkPlane)
	if cut != nil {
		defer func() { _ = cut.Restore(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	// Restore reconnects the endpoint; it does not restart a daemon that exited.
}

func ExamplePause() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image)
	if cluster != nil {
		defer func() { _ = cluster.Terminate(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		panic(err)
	}
	pause, err := fault.Pause(ctx, cluster, osds[0])
	if pause != nil {
		defer func() { _ = pause.Resume(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	// The process stays alive but silent. Resume does not restart it.
}
