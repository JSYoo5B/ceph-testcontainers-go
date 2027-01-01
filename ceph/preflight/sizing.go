package preflight

import (
	"math"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
)

// FixturePlan describes identical resident clusters. Zero Clusters selects one.
// Counts, shared tmpfs and writes are per cluster. BlockMiB and PerOSDMiB
// apply to each OSD and PerMonitorMiB to each monitor.
// ShortWorkload confirms the light, two-replica workload,
// official split images and default bridge described in the preflight guide.
// TotalPGs includes system and service pools. Architecture is amd64 (Linux)
// or arm64 (Docker Desktop). Use zero limits for disk, including volumes.
type FixturePlan struct {
	Release, Architecture                              string
	Clusters, Monitors, Managers, OSDs, TotalPGs       int
	ActiveMDS, ReplayMDS, StandbyMDS, Gateways         int
	Store                                              ceph.OSDObjectStore
	Benchmark                                          ceph.OSDBenchmarkPolicy
	MonitorVolumes, OSDVolume                          bool
	BlockMiB, SharedTmpfsMiB, PerOSDMiB, PerMonitorMiB int
	ShortWorkload                                      bool
	// CumulativeWriteMiB includes overwrites. Required for MemStore.
	CumulativeWriteMiB *int
}

// ResourceBudget describes one engine in whole MiB. Free values already
// exclude competing use. Limits are remaining headroom under all applicable
// constraints (use math.MaxInt64 if unconstrained). Reservations exclude amounts
// already deducted. MissingImagesMiB includes unique layers and unpack scratch
// still needed, zero for warm images. Nil pointers mean unknown.
type ResourceBudget struct {
	FreeMemoryMiB, FreeDiskMiB         *int64
	MemoryLimitMiB, DiskLimitMiB       *int64
	ReservedMemoryMiB, ReservedDiskMiB int64
	MissingImagesMiB                   *int64
}

// ResourceEstimate reports whole MiB. PartsMiB sum to DemandMiB across all
// clusters. DemandMiB excludes missing images, charged once against free disk.
// A nil MarginMiB means unknown, a negative margin gives the shortfall
// including any uncovered reservations and image costs.
type ResourceEstimate struct {
	PartsMiB             map[string]int64
	DemandMiB            int64
	UsableMiB, MarginMiB *int64
	Unknown              string
}

// SizingReport separates advisory demand from supply. Unsupported explains
// why both demands are unknown. Budget contains the inputs used for comparison.
// MeasuredRelease is the Ceph patch whose measurements gave the demand. It
// differs from Plan.Release when a patch uses the numbers of an earlier patch
// of its release line, and is empty without a demand.
type SizingReport struct {
	Plan            FixturePlan
	Budget          ResourceBudget
	Unsupported     string
	MeasuredRelease string
	Memory, Disk    ResourceEstimate
}

// EstimateResources compares a proposed fixture to a supplied budget without
// contacting Docker. It helps a test choose the topology and storage settings
// for a disposable fixture before ceph.Run. It never changes the fixture or
// decides admission.
//
//purpose:construction
func EstimateResources(p FixturePlan, b ResourceBudget) SizingReport {
	if p.Clusters == 0 {
		p.Clusters = 1
	}
	r := SizingReport{Plan: p, Budget: b, Unsupported: p.unsupported()}
	if r.Unsupported != "" {
		return r
	}
	sizing, _ := qualified.SizingOf(p.Release)
	r.MeasuredRelease = sizing.Measured
	mon, mgr, osd := 128, 160, 256
	if p.OSDs > 3 || p.TotalPGs > 17 {
		mon, mgr, osd = 160, 192, 288
	}
	managers := mgr + 128*(p.Managers-1) + sizing.ManagerMiB*p.Managers
	m := map[string]int64{"cache and kernel": 512, "toolkit": 64, "MON": int64(mon * p.Monitors), "MGR": int64(managers), "OSD": int64(osd * p.OSDs)}
	d := map[string]int64{"layers, scratch and logs": 512}
	if p.Monitors > 1 {
		m["control"] = 64
	}
	if p.ActiveMDS > 0 {
		m["active and replay MDS"] = 256 * int64(p.ActiveMDS+p.ReplayMDS)
		m["standby MDS"] = 128 * int64(p.StandbyMDS)
		m["RGW"] = 192 * int64(p.Gateways)
	}
	if p.PerMonitorMiB > 0 {
		m["MON tmpfs"] = int64(p.Monitors * p.PerMonitorMiB)
		m["MON keepers"] = 32 * int64(p.Monitors)
	} else {
		d["MON stores"] = 128 * int64(p.Monitors)
	}
	switch {
	case p.Store == ceph.OSDMemStore:
		writes := int64(p.OSDs * *p.CumulativeWriteMiB)
		m["MemStore heap"] = 2 * writes
		d["MemStore shutdown"] = writes
	case p.SharedTmpfsMiB > 0:
		m["shared tmpfs"] = int64(p.SharedTmpfsMiB)
		m["shared keeper"] = 32
	case p.PerOSDMiB > 0:
		m["OSD tmpfs"] = int64(p.PerOSDMiB * p.OSDs)
		m["OSD keepers"] = 32 * int64(p.OSDs)
	default:
		d["BlueStore blocks"] = int64(p.OSDs * p.BlockMiB)
		if p.OSDVolume {
			m["volume helper"] = 32
		}
	}
	r.Memory = compareResources(m, p.Clusters, 64, b.FreeMemoryMiB, b.MemoryLimitMiB, b.ReservedMemoryMiB, new(int64(0)))
	r.Disk = compareResources(d, p.Clusters, 0, b.FreeDiskMiB, b.DiskLimitMiB, b.ReservedDiskMiB, b.MissingImagesMiB)
	return r
}

func compareResources(parts map[string]int64, count int, shared int64, free, limit *int64, reserved int64, images *int64) ResourceEstimate {
	r := ResourceEstimate{PartsMiB: parts, DemandMiB: shared}
	for k, v := range parts {
		parts[k] = v * int64(count)
		r.DemandMiB += parts[k]
	}
	if shared > 0 {
		parts["reaper"] = shared
	}
	switch {
	case free == nil || *free < 0:
		r.Unknown = "missing or invalid free capacity after competing use"
	case limit == nil || *limit < 0:
		r.Unknown = "missing or invalid effective headroom"
	case reserved < 0:
		r.Unknown = "negative reservation"
	case images == nil || *images < 0:
		r.Unknown = "missing or invalid image preparation cost"
	case reserved > math.MaxInt64-r.DemandMiB-*images:
		r.Unknown = "deductions exceed representable range"
	default:
		usable := min(*free, *limit) - reserved - *images
		r.UsableMiB = new(max(0, usable))
		r.MarginMiB = new(usable - r.DemandMiB)
	}
	return r
}

// Match joint samples, not the Cartesian product of individual maxima.
func (p FixturePlan) unsupported() string {
	desktop := p.Architecture == "arm64"
	if !desktop && p.Architecture != "amd64" {
		return "unmeasured architecture; use amd64, or arm64 for Docker Desktop"
	}
	if reason := unsizedRelease(p.Release, p.Architecture, func(s qualified.Sizing) bool { return !desktop || s.Desktop }); reason != "" {
		return reason
	}
	if !p.ShortWorkload {
		return "short workload assumptions unconfirmed"
	}
	if p.Benchmark != ceph.OSDBenchmarkNative && p.Benchmark != ceph.OSDBenchmarkSkip {
		return "specify native or skipped startup calibration"
	}
	if p.Store == ceph.OSDMemStore && p.CumulativeWriteMiB == nil {
		return "MemStore requires cumulative writes"
	}
	if w := p.CumulativeWriteMiB; w != nil && (*w < 0 || *w > 48 || (p.TotalPGs != 17 && p.TotalPGs != 65 && *w > 32)) {
		return "writes outside short workload"
	}
	// Match complete rows. Use the closest row only to explain a refusal.
	var closest []string
	for _, sample := range measuredFixtures() {
		if desktop && !sample.desktop {
			continue
		}
		fields := p.differences(sample.plan)
		if len(fields) == 0 {
			return ""
		}
		if closest == nil || len(fields) < len(closest) {
			closest = fields
		}
	}
	return "unmeasured fixture; check " + strings.Join(closest, ", ")
}

// unsizedRelease refuses a release without an estimate for this use. It names
// the release that was found and only those that the same use accepts.
func unsizedRelease(release, use string, covers func(qualified.Sizing) bool) string {
	if sizing, ok := qualified.SizingOf(release); ok && covers(sizing) {
		return ""
	}
	reason := "no " + use + " demand was measured for Ceph " + release
	if why := qualified.Unsized[release]; why != "" {
		reason += " (" + why + ")"
	}
	return reason + "; " + use + " estimates exist for " + qualified.SizedText(covers)
}

type fixtureSample struct {
	plan    FixturePlan
	desktop bool
}

func measuredFixtures() []fixtureSample {
	var rows []fixtureSample
	add := func(p FixturePlan, desktop bool) { rows = append(rows, fixtureSample{p, desktop}) }
	base := FixturePlan{Clusters: 1, Monitors: 1, Managers: 1, OSDs: 2, TotalPGs: 9, Store: ceph.OSDBlueStore, BlockMiB: 1024}
	for _, benchmark := range []ceph.OSDBenchmarkPolicy{ceph.OSDBenchmarkNative, ceph.OSDBenchmarkSkip} {
		p := base
		p.Benchmark = benchmark
		add(p, false)
		volume, limited, mem, shared := p, p, p, p
		volume.MonitorVolumes, volume.OSDVolume = true, true
		limited.PerMonitorMiB, limited.PerOSDMiB = 128, 1280
		mem.Store, mem.BlockMiB = ceph.OSDMemStore, 128
		shared.SharedTmpfsMiB = 3072
		add(volume, false)
		add(limited, false)
		add(mem, false)
		add(shared, benchmark == ceph.OSDBenchmarkSkip)
		if benchmark == ceph.OSDBenchmarkNative {
			shared.OSDs = 3
			add(shared, true)
		}
	}
	p := base
	p.Benchmark, p.OSDs = ceph.OSDBenchmarkSkip, 4
	add(p, false)
	p.TotalPGs = 33
	add(p, false)
	p.Monitors, p.Managers, p.TotalPGs = 3, 2, 81
	p.ActiveMDS, p.ReplayMDS, p.StandbyMDS, p.Gateways = 1, 1, 1, 1
	add(p, true)
	p.OSDs, p.TotalPGs, p.StandbyMDS, p.BlockMiB = 3, 65, 0, 768
	add(p, false)
	p = base
	p.Benchmark, p.OSDs, p.TotalPGs, p.BlockMiB = ceph.OSDBenchmarkSkip, 3, 17, 768
	volume, limited, mem := p, p, p
	volume.Managers, volume.MonitorVolumes, volume.OSDVolume = 2, true, true
	limited.Monitors, limited.PerMonitorMiB, limited.PerOSDMiB = 3, 128, 1280
	mem.Store, mem.BlockMiB = ceph.OSDMemStore, 192
	add(volume, false)
	add(limited, false)
	add(mem, false)
	p.SharedTmpfsMiB = 3072
	add(p, true)
	p.Clusters = 2
	add(p, false)
	return rows
}

func (p FixturePlan) differences(q FixturePlan) []string {
	var fields []string
	if p.Clusters != q.Clusters {
		fields = append(fields, "Clusters")
	}
	if p.Monitors != q.Monitors {
		fields = append(fields, "Monitors")
	}
	if p.Managers != q.Managers {
		fields = append(fields, "Managers")
	}
	if p.OSDs != q.OSDs {
		fields = append(fields, "OSDs")
	}
	if p.TotalPGs != q.TotalPGs {
		fields = append(fields, "TotalPGs")
	}
	if p.ActiveMDS != q.ActiveMDS {
		fields = append(fields, "ActiveMDS")
	}
	if p.ReplayMDS != q.ReplayMDS {
		fields = append(fields, "ReplayMDS")
	}
	if p.StandbyMDS != q.StandbyMDS {
		fields = append(fields, "StandbyMDS")
	}
	if p.Gateways != q.Gateways {
		fields = append(fields, "Gateways")
	}
	if p.Store != q.Store {
		fields = append(fields, "Store")
	}
	if p.Benchmark != q.Benchmark {
		fields = append(fields, "Benchmark")
	}
	if p.MonitorVolumes != q.MonitorVolumes {
		fields = append(fields, "MonitorVolumes")
	}
	if p.OSDVolume != q.OSDVolume {
		fields = append(fields, "OSDVolume")
	}
	if p.BlockMiB != q.BlockMiB {
		fields = append(fields, "BlockMiB")
	}
	if p.SharedTmpfsMiB != q.SharedTmpfsMiB {
		fields = append(fields, "SharedTmpfsMiB")
	}
	if p.PerOSDMiB != q.PerOSDMiB {
		fields = append(fields, "PerOSDMiB")
	}
	if p.PerMonitorMiB != q.PerMonitorMiB {
		fields = append(fields, "PerMonitorMiB")
	}
	return fields
}
