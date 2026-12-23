package multisite_test

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

func ExampleTimingProfile() {
	// The incremental sync profile is qualified only for Ceph 19.2.7, 20.2.4, 20.2.5 and 21.2.1
	// gateways and refuses other releases, so this example names the official
	// 20.2.5 image.
	const image = "quay.io/ceph/ceph:v20.2.5"
	ctx := context.Background()
	source, err := ceph.Run(ctx, image)
	if source != nil {
		defer func() { _ = source.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	destination, err := ceph.Run(ctx, image)
	if destination != nil {
		defer func() { _ = destination.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	link, err := multisite.Run(ctx, image, multisite.WithConfig(multisite.Config{
		Source: source, Destination: destination,
		Timing: multisite.TimingProfile{IncrementalSync: true},
	}))
	if link != nil {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := link.Terminate(cleanup); err != nil {
				panic(err)
			}
		}()
	}
	if err != nil {
		panic(err)
	}
	// Prepare metadata readiness barriers before object writes; the native
	// gateways keep their ordinary sync leases and notifications.
}
