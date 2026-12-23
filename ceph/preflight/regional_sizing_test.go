package preflight_test

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

const receiverImage = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-rbd-aux"

func regionalOptions(count int) []testcontainers.ContainerCustomizer {
	osds := []ceph.OSDConfig{{Zone: "a"}, {Zone: "b"}}
	if count == 3 {
		osds = append(osds, ceph.OSDConfig{Zone: "b"})
	}
	return []testcontainers.ContainerCustomizer{
		sizingImages(), ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
		ceph.WithZoneConfig(ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage("ghcr.io/jsyoo5b/ceph-testcontainers-images:extension-netem-v1")),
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

func TestRBDResourceProfiles(t *testing.T) {
	plain := regionalOptions(2)[:2]
	startup := preflight.EstimateStartup(preflight.StartupPlan{Package: "rbd", Architecture: "amd64", ShortWorkload: true}, preflight.ResourceBudget{}, "", plain...)
	if startup.Unsupported != "" || startup.Memory.DemandMiB != 1440 || startup.Disk.DemandMiB != 2688 {
		t.Fatal(startup)
	}
	source := regionalOptions(2)
	destination := regionalOptions(3)
	for _, tc := range []struct {
		source, destination  []testcontainers.ContainerCustomizer
		mirror               string
		resident, peak, disk int64
	}{
		{plain, nil, "", 192, 448, 2688},
		{source, nil, "", 208, 480, 2688},
		{source, destination, receiverImage, 448, 832, 6400},
	} {
		p := preflight.RBDPlan{Source: tc.source, Destination: tc.destination, MirrorImage: tc.mirror, Architecture: "amd64", Idle: true}
		r := preflight.EstimateRBDResources(p, preflight.ResourceBudget{})
		if r.Unsupported != "" || r.Resident.DemandMiB != tc.resident || r.Peak.DemandMiB != tc.peak || r.Disk.DemandMiB != tc.disk || r.Peak.MarginMiB != nil || r.Peak.PartsMiB["reaper"] != 16 {
			t.Fatal(r)
		}
	}
	if r := preflight.EstimateStartup(preflight.StartupPlan{Package: "rbd", Architecture: "amd64", ShortWorkload: true}, preflight.ResourceBudget{}, "", source...); r.Unsupported == "" || r.Memory.DemandMiB != 0 {
		t.Fatal(r)
	}
	for _, p := range []preflight.RBDPlan{
		{Source: source, Architecture: "arm64", Idle: true},
		{Source: source, Architecture: "amd64"},
		{Source: source, Architecture: "amd64", Idle: true, Destination: source, MirrorImage: receiverImage},
		{Source: source, Architecture: "amd64", Idle: true, Destination: destination, MirrorImage: "other"},
		{Source: plain, Architecture: "amd64", Idle: true, Destination: destination, MirrorImage: receiverImage},
		{Source: append(regionalOptions(2), rbd.WithPools()), Architecture: "amd64", Idle: true},
		{Source: append(regionalOptions(2), ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork())), Architecture: "amd64", Idle: true},
		{Source: []testcontainers.ContainerCustomizer{ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.7-essential", Client: "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.7-client"})), plain[1]}, Architecture: "amd64", Idle: true},
	} {
		if r := preflight.EstimateRBDResources(p, preflight.ResourceBudget{}); r.Unsupported == "" || r.Peak.DemandMiB != 0 {
			t.Fatal(r)
		}
	}
}
