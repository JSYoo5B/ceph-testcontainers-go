package override_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// A client can be rejected by an entry that the test did not add. Before
// attributing a rejection to a short fence, check that its original entry is
// still the listed one.
func ExampleBlocklistHandle_Status() {
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.6")
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	// The address of the connected client, from librados rados_getaddrs.
	const session = "192.0.2.7:0/1234"
	fence, err := override.AddBlocklist(ctx, cluster, session, 30*time.Second)
	defer func() { _ = fence.Restore(context.Background()) }()
	if err != nil {
		panic(err)
	}
	// Let the stale client retry here, and record how its requests fail.
	status, err := fence.Status(ctx)
	if err != nil {
		panic(err)
	}
	switch status.State {
	case override.BlocklistEntryUnchanged:
		fmt.Println("the fence is still the original entry")
	case override.BlocklistEntryAbsent:
		// Expiry and an explicit removal look the same.
		fmt.Println("the fence is gone")
	case override.BlocklistEntryChanged:
		fmt.Println("something else renewed the fence until", status.CurrentUntil)
	}
}
