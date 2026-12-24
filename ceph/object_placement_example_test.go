package ceph_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Select an acting primary before injecting a fault. The object need
// not exist yet. Use a separate client to test the effects of the fault.
func ExamplePool_ObjectPlacement() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)))
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "app", Application: "rados", Replicas: 2, MinSize: 1, PGNum: 8})
	if err != nil {
		panic(err)
	}
	mapping, err := pool.ObjectPlacement(ctx, "tenant", "invoice")
	if err != nil {
		panic(err)
	}
	if mapping.ActingPrimary >= 0 {
		fmt.Printf("PG %s has acting primary osd.%d at epoch %d\n", mapping.PGID, mapping.ActingPrimary, mapping.OSDMapEpoch)
	}
}

func ExampleObserver_CRUSHHierarchy() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)))
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		panic(err)
	}
	hierarchy, err := observer.CRUSHHierarchy(ctx)
	if err != nil {
		panic(err)
	}
	for _, bucket := range hierarchy.Buckets {
		fmt.Println(bucket.Name, bucket.Type, bucket.Weight)
	}
}
