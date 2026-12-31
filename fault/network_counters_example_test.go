package fault_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

// A positive total can predate the workload, and a subtraction across a reset
// wraps around. Bracket the workload with two samples of one lease, and
// subtract only after CheckComparable: 90 then 90 packets is an observed
// change of zero, while 90 then 4 is refused.
func ExampleNetworkCounterSample_CheckComparable() {
	const image = "quay.io/ceph/ceph:v20.2.6"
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
	before, err := lease.Counters(ctx)
	if err != nil {
		panic(err)
	}
	// Run the client workload here, and keep the bytes the client received.
	after, err := lease.Counters(ctx)
	if err != nil {
		panic(err)
	}
	if err := after.CheckComparable(before, fault.NetworkCounterPackets); err != nil {
		panic(err)
	}
	last, _ := after.Value(fault.NetworkCounterPackets)
	first, _ := before.Value(fault.NetworkCounterPackets)
	fmt.Println("packets that crossed the shaped qdisc:", last-first)
	// The threshold is the test's. Judge the workload by what the client saw:
	// the difference does not say which request a packet belonged to.
}
