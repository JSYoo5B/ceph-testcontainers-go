package ceph_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Out OSDs and zero-total reports cannot establish that a device is full.
func ExampleOSDContainer_Capacity() {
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
	for _, osd := range osds {
		sample, err := osd.Capacity(ctx)
		if err != nil {
			fmt.Printf("osd.%d capacity unavailable: %v\n", osd.ID, err)
			continue
		}
		if sample.TotalBytes != nil && sample.AvailableBytes != nil {
			fmt.Printf("osd.%d (%s) reported %d available bytes\n", sample.ID, sample.UUID, *sample.AvailableBytes)
		}
	}
}
