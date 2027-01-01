package preflight

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func sharedPlan() FixturePlan {
	return FixturePlan{Release: "20.2.6", Architecture: "amd64", Clusters: 1, Monitors: 1, Managers: 1, OSDs: 3, TotalPGs: 9,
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
		for _, release := range qualified.Sized() {
			sizing, _ := qualified.SizingOf(release)
			want := tc.tentacle
			if sizing.ManagerMiB != 0 {
				want = tc.squid
			}
			p := tc.p
			p.Release = release
			r := EstimateResources(p, ResourceBudget{})
			if r.MeasuredRelease != sizing.Measured {
				t.Fatalf("Ceph %s: measured release %q, want %q", release, r.MeasuredRelease, sizing.Measured)
			}
			if r.Memory.DemandMiB != want || r.Disk.DemandMiB != tc.disk || r.Memory.MarginMiB != nil || r.Disk.MarginMiB != nil {
				t.Fatalf("%+v", r)
			}
			for _, e := range []ResourceEstimate{r.Memory, r.Disk} {
				var total int64
				for _, part := range e.PartsMiB {
					total += part
				}
				if total != e.DemandMiB || e.Unknown == "" {
					t.Fatal(e)
				}
			}
		}
	}
	mem.CumulativeWriteMiB = nil
	shared.Architecture = "arm64"
	if EstimateResources(shared, ResourceBudget{}).Memory.DemandMiB != 4800 {
		t.Fatal("Desktop example")
	}
	shared.Release = "19.2.8"
	pair.Clusters = 3
	limited.OSDVolume = true
	services.TotalPGs = 17
	volume.ShortWorkload = false
	for _, p := range []FixturePlan{mem, shared, pair, limited, services, volume, {}} {
		if r := EstimateResources(p, ResourceBudget{}); r.Unsupported == "" || r.Memory.MarginMiB != nil || r.Disk.MarginMiB != nil {
			t.Fatal(r)
		}
	}
}

func TestSizingSupply(t *testing.T) {
	b := ResourceBudget{FreeMemoryMiB: new(int64(6000)), MemoryLimitMiB: new(int64(5000)), ReservedMemoryMiB: 300, FreeDiskMiB: new(int64(900)), DiskLimitMiB: new(int64(1000)), ReservedDiskMiB: 60, MissingImagesMiB: new(int64(300))}
	r := EstimateResources(sharedPlan(), b)
	if *r.Memory.MarginMiB != -100 || *r.Disk.MarginMiB != -100 {
		t.Fatal(r)
	}
	b.MissingImagesMiB = nil
	b.ReservedMemoryMiB = 0
	r = EstimateResources(sharedPlan(), b)
	if *r.Memory.MarginMiB != 200 || r.Disk.MarginMiB != nil || r.Disk.Unknown == "" {
		t.Fatal(r)
	}
	b.MissingImagesMiB = new(int64(1000))
	b.MemoryLimitMiB = nil
	r = EstimateResources(sharedPlan(), b)
	if r.Memory.MarginMiB != nil || *r.Disk.MarginMiB != -800 || *r.Disk.UsableMiB != 0 {
		t.Fatal(r)
	}
}

func TestSizingEnginePartialSample(t *testing.T) {
	ctr := &testContainer{run: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{Stdout: []byte("?\n900\n")}, nil
	}}
	c := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: ctr}}}, nil)
	b := ResourceBudget{FreeMemoryMiB: new(int64(6000)), MemoryLimitMiB: new(int64(5000)), FreeDiskMiB: new(int64(200)), DiskLimitMiB: new(int64(1000)), MissingImagesMiB: new(int64(0))}
	sample, err := c.observeResources(t.Context(), "essential", "amd64", b)
	r := EstimateResources(sharedPlan(), sample)
	if err == nil || sample.FreeMemoryMiB != nil || sample.FreeDiskMiB == nil || *sample.FreeDiskMiB != 900 || sample.MemoryLimitMiB != b.MemoryLimitMiB || *b.FreeMemoryMiB != 6000 || *b.FreeDiskMiB != 200 || r.Memory.MarginMiB != nil || r.Memory.DemandMiB != 4800 || *r.Disk.MarginMiB != 260 || ctr.terminated != 1 {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestSizingRejectsBlankImageBeforeEngineSelection(t *testing.T) {
	c := checker{engine: func(context.Context) (engineClient, error) {
		t.Fatal("selected Docker for a blank image")
		return nil, nil
	}}
	for _, image := range []string{"", " \t"} {
		sample, err := c.observeResources(t.Context(), image, "amd64", ResourceBudget{})
		r := EstimateResources(sharedPlan(), sample)
		if !errors.Is(err, ceph.ErrInvalidRequest) || r.Memory.DemandMiB != 4800 || r.Disk.DemandMiB != 640 {
			t.Fatalf("image %q: report %+v, error %v", image, r, err)
		}
	}
}

func TestSizingDefaultsAndRefusal(t *testing.T) {
	p := sharedPlan()
	p.Clusters = 0
	if r := EstimateResources(p, ResourceBudget{}); r.Plan.Clusters != 1 || r.Memory.DemandMiB != 4800 {
		t.Fatal(r)
	}
	p.TotalPGs = 12
	if r := EstimateResources(p, ResourceBudget{}); !strings.Contains(r.Unsupported, "TotalPGs") {
		t.Fatal(r)
	}
}

func TestSizingSuggestsOnlyReleasesThatWork(t *testing.T) {
	for _, tc := range []struct{ architecture, release string }{
		{"amd64", "21.2.2"}, {"amd64", "18.2.8"}, {"arm64", "21.2.2"}, {"arm64", "19.2.8"},
	} {
		p := sharedPlan()
		p.Release, p.Architecture = tc.release, tc.architecture
		r := EstimateResources(p, ResourceBudget{})
		found, suggested, _ := strings.Cut(r.Unsupported, "; ")
		if r.MeasuredRelease != "" || r.Memory.DemandMiB != 0 || !strings.Contains(found, "Ceph "+tc.release) || !strings.Contains(found, qualified.Unsized[tc.release]) {
			t.Errorf("Ceph %s on %s: %+v", tc.release, tc.architecture, r)
		}
		for _, release := range qualified.Sized() {
			p.Release = release
			works := EstimateResources(p, ResourceBudget{}).Unsupported == ""
			if names := strings.Contains(suggested, release+" (with") || strings.Contains(suggested, release+",") || strings.HasSuffix(suggested, release); names != works {
				t.Errorf("%q on %s: suggests %s = %t, which works = %t", r.Unsupported, tc.architecture, release, names, works)
			}
		}
	}
	p := sharedPlan()
	p.Architecture = "s390x"
	if r := EstimateResources(p, ResourceBudget{}); !strings.Contains(r.Unsupported, "unmeasured architecture") {
		t.Errorf("unknown architecture: %q", r.Unsupported)
	}
}

func TestSamplingCauses(t *testing.T) {
	for _, tc := range []struct {
		start testStart
		want  error
	}{
		{testStart{err: &pullError{errors.New("denied")}}, ceph.ErrImageCapability},
		{testStart{ctr: &testContainer{run: reply("", 127, "")}}, ceph.ErrImageCapability},
		{testStart{ctr: &testContainer{run: func(context.Context, []string) (supervised.Report, error) {
			return supervised.Report{}, context.Canceled
		}}}, context.Canceled},
	} {
		c := probeChecker(linuxEngine(), &testProbes{starts: []testStart{tc.start}}, nil)
		b, err := c.observeResources(t.Context(), "essential", "amd64", ResourceBudget{FreeDiskMiB: new(int64(99))})
		if !errors.Is(err, tc.want) || b.FreeDiskMiB != nil {
			t.Fatalf("%+v %v", b, err)
		}
	}
}

func TestSizingArchitecture(t *testing.T) {
	c := probeChecker(linuxEngine(), &testProbes{}, nil)
	for _, arch := range []string{"", "x86_64", "arm64"} {
		_, err := c.observeResources(t.Context(), "essential", arch, ResourceBudget{})
		if errors.Is(err, ceph.ErrInvalidRequest) != (arch != "arm64") || errors.Is(err, ceph.ErrEnvironmentUnavailable) != (arch == "arm64") {
			t.Errorf("architecture %q: %v", arch, err)
		}
	}
}
