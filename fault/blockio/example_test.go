package blockio_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
)

func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	// HelperImage is the published helper; any image that meets its contract works.
	backend, err := blockio.Run(ctx, blockio.HelperImage, blockio.WithConfig(blockio.Config{Size: 1 << 30}))
	if backend != nil {
		defer func() { _ = backend.Terminate(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	cluster, err := ceph.Run(ctx, image,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithPoolDefaults(1, 1)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
	if cluster != nil {
		// This defer runs before backend cleanup: the OSD consumes its device.
		defer func() { _ = cluster.Terminate(ctx) }()
	}
	if err != nil {
		panic(err)
	}
	if _, err := backend.AttachOSD(ctx, cluster); err != nil {
		panic(err)
	}
	if err := backend.Apply(ctx, blockio.Profile{Delay: 250 * time.Millisecond}); err != nil {
		panic(err)
	}
	// Requested only repeats the call. Live comes from the kernel's table, and
	// it counts only when no transition is unfinished.
	status, err := backend.Status(ctx)
	if err != nil {
		panic(err)
	}
	if !status.Live.Settled || status.Live.Kind != blockio.LiveDelay || status.Live.Delay != 250*time.Millisecond {
		panic(fmt.Sprintf("live device profile: %+v", status.Live))
	}
	// Exercise the SUT here and measure its I/O independently of the table.
	if err := backend.Restore(ctx); err != nil {
		panic(err)
	}
	if status, err = backend.Status(ctx); err != nil {
		panic(err)
	}
	if !status.Live.Settled || status.Live.Kind != blockio.LiveLinear {
		panic(fmt.Sprintf("restored device profile: %+v", status.Live))
	}
	// Restore changes the device table; restarting an exited OSD is separate.
}
