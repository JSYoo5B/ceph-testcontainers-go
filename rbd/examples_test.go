package rbd_test

import (
	"context"
	"log"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

// WithPools replaces the default pool selection. Wait for PG peering
// before issuing I/O against the selected pool.
func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.5"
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
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		panic(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		panic(err)
	}
	// Connect the client to volumes, the only selected RBD pool.
}

// The rbd application label alone does not initialize pool metadata.
// Initialize the pool before creating a namespace.
func ExampleInitPool() {
	const image = "quay.io/ceph/ceph:v20.2.5"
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
