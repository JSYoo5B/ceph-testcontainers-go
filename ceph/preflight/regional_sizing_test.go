package preflight_test

import (
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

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
		if r.Unsupported != "" || r.MeasuredRelease != "20.2.5" || r.Resident.DemandMiB != tc.resident || r.Peak.DemandMiB != tc.peak || r.Disk.DemandMiB != tc.disk || r.Peak.MarginMiB != nil || r.Peak.PartsMiB["reaper"] != 16 {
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
		{Source: []testcontainers.ContainerCustomizer{sizingRelease("19.2.8"), plain[1]}, Architecture: "amd64", Idle: true},
		{Source: source, Architecture: "amd64", Idle: true, Destination: append([]testcontainers.ContainerCustomizer{sizingRelease("20.2.5")}, destination[1:]...), MirrorImage: receiverImage},
	} {
		if r := preflight.EstimateRBDResources(p, preflight.ResourceBudget{}); r.Unsupported == "" || r.Peak.DemandMiB != 0 {
			t.Fatal(r)
		}
	}
}

func TestRBDResourcesSuggestOnlyReleasesThatWork(t *testing.T) {
	plan := func(release string) preflight.RBDPlan {
		return preflight.RBDPlan{Architecture: "amd64", Idle: true, Source: []testcontainers.ContainerCustomizer{
			sizingRelease(release), ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip))}}
	}
	for _, refused := range []string{"21.2.2", "19.2.8"} {
		r := preflight.EstimateRBDResources(plan(refused), preflight.ResourceBudget{})
		found, suggested, _ := strings.Cut(r.Unsupported, "; ")
		if !strings.Contains(found, "Ceph "+refused) {
			t.Errorf("Ceph %s: %q", refused, r.Unsupported)
		}
		for _, release := range qualified.Sized() {
			works := preflight.EstimateRBDResources(plan(release), preflight.ResourceBudget{}).Unsupported == ""
			if names := strings.Contains(suggested, release); names != works {
				t.Errorf("%q suggests %s = %t, which works = %t", r.Unsupported, release, names, works)
			}
		}
	}
}
