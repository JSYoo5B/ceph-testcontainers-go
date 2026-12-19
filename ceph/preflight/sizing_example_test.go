package preflight_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
)

func ExampleEstimateResources() {
	p := preflight.FixturePlan{
		Release: "20.2.5", Architecture: "amd64", ShortWorkload: true,
		Monitors: 1, Managers: 1, OSDs: 3, TotalPGs: 17,
		Store: ceph.OSDBlueStore, Benchmark: ceph.OSDBenchmarkSkip,
		BlockMiB: 768, SharedTmpfsMiB: 3072, CumulativeWriteMiB: new(48),
	}
	b := preflight.ResourceBudget{
		FreeMemory: new(int64(10000)), MemoryLimit: new(int64(8192)),
		FreeDisk: new(int64(4096)), DiskLimit: new(int64(4096)),
		MissingImages: new(int64(0)),
	}
	for _, count := range []int{1, 2} {
		p.Clusters = count
		r := preflight.EstimateResources(p, b)
		if r.Unsupported != "" || r.Memory.Margin == nil || r.Disk.Margin == nil {
			fmt.Println(r.Unsupported, r.Memory.Unknown, r.Disk.Unknown)
			continue
		}
		fmt.Printf("clusters=%d: memory %+d MiB, disk %+d MiB\n", p.Clusters, *r.Memory.Margin, *r.Disk.Margin)
	}
	// Output:
	// clusters=1: memory +3392 MiB, disk +3456 MiB
	// clusters=2: memory -1344 MiB, disk +2816 MiB
}
