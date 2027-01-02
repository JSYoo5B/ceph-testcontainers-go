package ceph_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Check peers separately. An isolated monitor may report no quorum while
// the others still serve clients.
func ExampleMonitorContainer_LocalStatus() {
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.6", ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)))
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	monitors, err := cluster.Monitors(ctx)
	if err != nil {
		panic(err)
	}
	// ... exercise the service while a monitor is isolated ...
	for _, mon := range monitors {
		sample, err := mon.LocalStatus(ctx)
		if err != nil {
			fmt.Printf("mon.%s unavailable: %v\n", mon.DaemonName, err)
			continue
		}
		fmt.Printf("mon.%s %s at election %d reports %v\n", sample.Name, sample.State, sample.ElectionEpoch, sample.QuorumNames)
	}
}
