package preflight_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/testcontainers/testcontainers-go"
)

// The example takes every image from this one tag, which moves with the
// default release (.github/scripts/test_release_defaults.py).
const (
	splitImage    = "ghcr.io/jsyoo5b/ceph-testcontainers-"
	splitTag      = ":official-20.2.6"
	receiverImage = splitImage + "rbd-aux" + splitTag
)

func sizingImages() ceph.Option { return splitImages(splitTag) }

func splitImages(tag string) ceph.Option {
	return ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{
		Essential: splitImage + "essential" + tag, Client: splitImage + "client" + tag, RGW: splitImage + "rgw" + tag,
		CephFS: splitImage + "cephfs" + tag, RBDAux: splitImage + "rbd-aux" + tag,
	}))
}

func regionalOptions(count int) []testcontainers.ContainerCustomizer {
	osds := []ceph.OSDConfig{{Zone: "a"}, {Zone: "b"}}
	if count == 3 {
		osds = append(osds, ceph.OSDConfig{Zone: "b"})
	}
	return []testcontainers.ContainerCustomizer{
		sizingImages(), ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
		ceph.WithZoneConfig(ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(fault.NetemHelperImage)),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(osds...)),
	}
}

func ExampleEstimateRBDResources() {
	p := preflight.RBDPlan{Architecture: "amd64", Idle: true, Source: regionalOptions(2), Destination: regionalOptions(3), MirrorImage: receiverImage}
	b := preflight.ResourceBudget{FreeMemoryMiB: new(int64(4096)), MemoryLimitMiB: new(int64(700)), FreeDiskMiB: new(int64(8000)), DiskLimitMiB: new(int64(8000)), MissingImagesMiB: new(int64(100))}
	r := preflight.EstimateRBDResources(p, b)
	if r.Unsupported != "" || r.Peak.MarginMiB == nil || r.Resident.MarginMiB == nil || r.Disk.MarginMiB == nil {
		fmt.Println(r.Unsupported, r.Peak.Unknown, r.Disk.Unknown)
		return
	}
	fmt.Println(*r.Resident.MarginMiB, *r.Peak.MarginMiB, *r.Disk.MarginMiB)
	// Output: 252 -132 1500
}
