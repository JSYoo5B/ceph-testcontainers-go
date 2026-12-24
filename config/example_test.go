package config_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
)

// Register cleanup even if Run returns a startup error. This example uses
// an aggregate image with both cluster and client tools.
func ExampleDecode() {
	data, err := os.ReadFile("examples/volumes.fixture.yaml")
	if err != nil {
		panic(err)
	}
	opt, err := config.Decode(data)
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.6", opt)
	if cluster != nil {
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := cluster.Terminate(cleanup); err != nil {
				panic(err)
			}
		}()
	}
	if err != nil {
		panic(err)
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		panic(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		panic(err)
	}
	namespaces, err := rbd.ListNamespaces(ctx, cluster, "volumes")
	if err != nil {
		panic(err)
	}
	fmt.Println(namespaces)
}
