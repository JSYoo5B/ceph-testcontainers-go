package rbd_test

import (
	"context"
	"log"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

func ExampleRun() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	// Without WithPools, Run creates and initializes the replicated pool rbd.
	cluster, err := rbd.Run(ctx, image,
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	// Connect a native RBD client with cluster.ConnectionConfig().
}

func ExampleInitPool() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "images", Application: "rbd"})),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	if err := rbd.InitPool(ctx, cluster, "images"); err != nil {
		panic(err)
	}
	namespace, err := rbd.CreateNamespace(ctx, cluster, "images", "tenant-a")
	if err != nil {
		panic(err)
	}
	// Pass namespace.PoolName() and namespace.Name() to a native RBD client.
	// Images, snapshots and trash must be removed before deleting the namespace.
	if err := namespace.Remove(ctx); err != nil {
		panic(err)
	}
}
