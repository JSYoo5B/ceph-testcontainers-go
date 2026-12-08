package ceph_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
)

// The baseline is buffered before WatchMonitors returns, so the MON stops
// only after the watch has a known quorum. The event that shows the stopped
// MON out of the quorum but still in the monmap advances the test. This
// example is compiled, not run.
func ExampleObserver_WatchMonitors() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)))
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
	monitors, err := cluster.Monitors(ctx)
	if err != nil {
		panic(err)
	}
	watch, err := observer.WatchMonitors(ctx, ceph.WatchConfig{})
	if err != nil {
		panic(err)
	}
	defer func() { _ = watch.Stop() }() // before the cluster's Terminate
	baseline := <-watch.Events()
	stopped := monitors[len(monitors)-1]
	grace := 10 * time.Second
	if err := stopped.Stop(ctx, &grace); err != nil {
		panic(err)
	}
	// ... the SUT runs with the remaining majority ...
	for event := range watch.Events() {
		if event.Kind == ceph.WatchGap {
			continue // an election in progress, not an empty quorum
		}
		evaluation, err := expect.Monitors{Quorum: []string{stopped.DaemonName}}.Evaluate(event.Status)
		if err != nil {
			panic(err)
		}
		// The MON is still a member and is out of the quorum.
		if slices.ContainsFunc(evaluation.Mismatches, func(m expect.MonitorMismatch) bool { return m.Reason == expect.MonitorMismatchOutOfQuorum }) {
			fmt.Printf("mon.%s left quorum %v at election epoch %d (baseline %d)\n", stopped.DaemonName, event.Status.QuorumNames, event.Status.ElectionEpoch, baseline.Status.ElectionEpoch)
			return
		}
	}
	panic(watch.Stop()) // the watch ended before the MON left the quorum
}
