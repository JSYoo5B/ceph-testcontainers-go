package expect_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
)

// Three different OSDs hold the object, but two of them share host-a.
func ExampleObjectDomains_Evaluate() {
	const fsid = "44444444-4444-4444-8444-444444444444"
	host := func(id int, name string, osds ...int) ceph.CRUSHBucket {
		b := ceph.CRUSHBucket{ID: id, Name: name, Type: "host"}
		for _, osd := range osds {
			b.Children = append(b.Children, ceph.CRUSHChild{ID: osd, Weight: 1})
		}
		return b
	}
	placement := ceph.PoolPlacement{CRUSHRoot: "default", FailureDomain: "host"}
	hierarchy := ceph.CRUSHHierarchy{FSID: fsid, Epoch: 31,
		Buckets: []ceph.CRUSHBucket{
			{ID: -1, Name: "default", Type: "root", Children: []ceph.CRUSHChild{{ID: -2}, {ID: -3}, {ID: -4}}},
			host(-2, "host-a", 0, 1), host(-3, "host-b", 2), host(-4, "host-c", 3),
		},
		Devices: []ceph.CRUSHDevice{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}},
		Pools:   []ceph.CRUSHPool{{ID: 5, Name: "orders", Placement: &placement}},
	}
	object := ceph.ObjectPlacement{FSID: fsid, PoolID: 5, PoolName: "orders", Object: "invoice", OSDMapEpoch: 31, PGID: "5.3",
		Up: []int{0, 2, 3}, Acting: []int{0, 1, 2}}

	for _, replicas := range []expect.ObjectReplicas{expect.ObjectReplicasUp, expect.ObjectReplicasActing} {
		want := expect.ObjectDomains{Pool: ceph.PoolState{ID: 5}, Object: "invoice", Replicas: replicas, Size: 3, Placement: placement}
		result, err := want.Evaluate(object, hierarchy)
		if err != nil {
			panic(err) // errors.Is(err, ceph.ErrSampleChanged): read both again
		}
		fmt.Println(replicas, result.Matched, result.Mismatches)
	}
	// Output:
	// up true []
	// acting false [host host-a (-2) shared-domain: want one replica, observed osds [0 1]]
}
