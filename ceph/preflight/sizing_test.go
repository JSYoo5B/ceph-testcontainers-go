package preflight

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func sharedPlan() FixturePlan {
	return FixturePlan{Release: "20.2.5", Architecture: "amd64", Clusters: 1, Monitors: 1, Managers: 1, OSDs: 3, TotalPGs: 9,
		Store: ceph.OSDBlueStore, Benchmark: ceph.OSDBenchmarkNative, BlockMiB: 1024, SharedTmpfsMiB: 3072, ShortWorkload: true}
}

func TestSizingMeasurements(t *testing.T) {
	shared := sharedPlan()
	base := shared
	base.TotalPGs, base.BlockMiB, base.SharedTmpfsMiB, base.Benchmark, base.CumulativeWriteMiB = 17, 768, 0, ceph.OSDBenchmarkSkip, new(48)
	services, pair, volume, limited, mem := base, base, base, base, base
	services.Monitors, services.Managers, services.TotalPGs = 3, 2, 65
	services.ActiveMDS, services.ReplayMDS, services.Gateways = 1, 1, 1
	pair.Clusters, pair.SharedTmpfsMiB = 2, 3072
	volume.Managers, volume.MonitorVolumes, volume.OSDVolume = 2, true, true
	limited.Monitors, limited.PerMonitorMiB, limited.PerOSDMiB = 3, 128, 1280
	mem.Store, mem.BlockMiB = ceph.OSDMemStore, 192
	for _, tc := range []struct {
		p                     FixturePlan
		tentacle, squid, disk int64
	}{
		{shared, 4800, 5056, 640}, {services, 3072, 3584, 3200}, {pair, 9536, 10048, 1280},
		{volume, 1856, 2368, 2944}, {limited, 6432, 6688, 512}, {mem, 1984, 2240, 784},
	} {
		for release, want := range map[string]int64{"19.2.7": tc.squid, "20.2.5": tc.tentacle} {
			p := tc.p
			p.Release = release
			r := EstimateResources(p, ResourceBudget{})
			if r.Memory.Demand != want || r.Disk.Demand != tc.disk || r.Memory.Margin != nil || r.Disk.Margin != nil {
				t.Fatalf("%+v", r)
			}
			for _, e := range []ResourceEstimate{r.Memory, r.Disk} {
				var total int64
				for _, part := range e.Parts {
					total += part
				}
				if total != e.Demand || e.Unknown == "" {
					t.Fatal(e)
				}
			}
		}
	}
	mem.CumulativeWriteMiB = nil
	shared.Architecture = "arm64"
	if EstimateResources(shared, ResourceBudget{}).Memory.Demand != 4800 {
		t.Fatal("Desktop example")
	}
	shared.Release = "19.2.7"
	pair.Clusters = 3
	limited.OSDVolume = true
	services.TotalPGs = 17
	volume.ShortWorkload = false
	for _, p := range []FixturePlan{mem, shared, pair, limited, services, volume, {}} {
		if r := EstimateResources(p, ResourceBudget{}); r.Unsupported == "" || r.Memory.Margin != nil || r.Disk.Margin != nil {
			t.Fatal(r)
		}
	}
}

func TestSizingSupply(t *testing.T) {
	b := ResourceBudget{FreeMemory: new(int64(6000)), MemoryLimit: new(int64(5000)), ReservedMemory: 300, FreeDisk: new(int64(900)), DiskLimit: new(int64(1000)), ReservedDisk: 60, MissingImages: new(int64(300))}
	r := EstimateResources(sharedPlan(), b)
	if *r.Memory.Margin != -100 || *r.Disk.Margin != -100 {
		t.Fatal(r)
	}
	b.MissingImages = nil
	b.ReservedMemory = 0
	r = EstimateResources(sharedPlan(), b)
	if *r.Memory.Margin != 200 || r.Disk.Margin != nil || r.Disk.Unknown == "" {
		t.Fatal(r)
	}
	b.MissingImages = new(int64(1000))
	b.MemoryLimit = nil
	r = EstimateResources(sharedPlan(), b)
	if r.Memory.Margin != nil || *r.Disk.Margin != -800 || *r.Disk.Usable != 0 {
		t.Fatal(r)
	}
}

func TestSizingEnginePartialSample(t *testing.T) {
	ctr := &testContainer{run: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{Stdout: []byte("?\n900\n")}, nil
	}}
	c := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: ctr}}}, nil)
	b := ResourceBudget{FreeMemory: new(int64(6000)), MemoryLimit: new(int64(5000)), FreeDisk: new(int64(200)), DiskLimit: new(int64(1000)), MissingImages: new(int64(0))}
	r, err := c.observeResources(t.Context(), "essential", sharedPlan(), b)
	if err == nil || r.Memory.Margin != nil || r.Memory.Demand != 4800 || *r.Disk.Margin != 260 || ctr.terminated != 1 {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestSizingRejectsBlankImageBeforeEngineSelection(t *testing.T) {
	c := checker{engine: func(context.Context) (engineClient, error) {
		t.Fatal("selected Docker for a blank image")
		return nil, nil
	}}
	for _, image := range []string{"", " \t"} {
		r, err := c.observeResources(t.Context(), image, sharedPlan(), ResourceBudget{})
		if !errors.Is(err, ceph.ErrInvalidRequest) || r.Memory.Demand != 4800 || r.Disk.Demand != 640 {
			t.Fatalf("image %q: report %+v, error %v", image, r, err)
		}
	}
}
