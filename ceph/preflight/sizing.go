package preflight

import (
	"math"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// FixturePlan describes identical resident clusters. Counts, limits and writes
// are per cluster. ShortWorkload confirms the light, two-replica workload,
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
// constraints (use free if unconstrained). Reservations exclude amounts
// already deducted. MissingImages includes unique layers and unpack scratch
// still needed, zero for warm images. Nil pointers mean unknown.
type ResourceBudget struct {
	FreeMemory, FreeDisk         *int64
	MemoryLimit, DiskLimit       *int64
	ReservedMemory, ReservedDisk int64
	MissingImages                *int64
}

// ResourceEstimate reports whole MiB. Parts sum to Demand across all
// clusters. Demand excludes missing images, charged once against free disk.
// A nil Margin means unknown, a negative margin gives the shortfall
// including any uncovered reservations and image costs.
type ResourceEstimate struct {
	Parts          map[string]int64
	Demand         int64
	Usable, Margin *int64
	Unknown        string
}

// SizingReport separates advisory demand from supply. Unsupported explains
// why both demands are unknown. Budget contains the inputs used for comparison.
type SizingReport struct {
	Plan         FixturePlan
	Budget       ResourceBudget
	Unsupported  string
	Memory, Disk ResourceEstimate
}

// EstimateResources compares a proposed fixture to a supplied budget without
// contacting Docker. It helps a test choose the topology and storage settings
// for a disposable fixture before ceph.Run. It never changes the fixture or
// decides admission.
//
//purpose:construction
func EstimateResources(p FixturePlan, b ResourceBudget) SizingReport {
	r := SizingReport{Plan: p, Budget: b, Unsupported: p.unsupported()}
	if r.Unsupported != "" {
		return r
	}
	mon, mgr, osd := 128, 160, 256
	if p.OSDs > 3 || p.TotalPGs > 17 {
		mon, mgr, osd = 160, 192, 288
	}
	managers := mgr + 128*(p.Managers-1)
	if p.Release == "19.2.7" {
		managers += 256 * p.Managers
	}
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
	r.Memory = compareResources(m, p.Clusters, 64, b.FreeMemory, b.MemoryLimit, b.ReservedMemory, new(int64(0)))
	r.Disk = compareResources(d, p.Clusters, 0, b.FreeDisk, b.DiskLimit, b.ReservedDisk, b.MissingImages)
	return r
}

func compareResources(parts map[string]int64, count int, shared int64, free, limit *int64, reserved int64, images *int64) ResourceEstimate {
	r := ResourceEstimate{Parts: parts, Demand: shared}
	for k, v := range parts {
		parts[k] = v * int64(count)
		r.Demand += parts[k]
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
	case reserved > math.MaxInt64-r.Demand-*images:
		r.Unknown = "deductions exceed representable range"
	default:
		usable := min(*free, *limit) - reserved - *images
		r.Usable = new(max(0, usable))
		r.Margin = new(usable - r.Demand)
	}
	return r
}

// Match joint samples, not the Cartesian product of individual maxima.
func (p FixturePlan) unsupported() string {
	if p.Release != "20.2.5" && p.Release != "19.2.7" {
		return "unmeasured release"
	}
	desktop := p.Architecture == "arm64" && p.Release == "20.2.5"
	if !desktop && p.Architecture != "amd64" {
		return "unmeasured architecture or release pairing"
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
	if p.measured(desktop) {
		return ""
	}
	return "unmeasured combination of resident count, daemon roles, PGs, calibration or storage"
}

func (p FixturePlan) measured(desktop bool) bool {
	single := p.Clusters == 1
	skip := p.Benchmark == ceph.OSDBenchmarkSkip
	basic := p.Monitors == 1 && p.Managers == 1
	noServices := p.ActiveMDS == 0 && p.ReplayMDS == 0 && p.StandbyMDS == 0 && p.Gateways == 0
	service := p.Monitors == 3 && p.Managers == 2 && p.ActiveMDS == 1 && p.ReplayMDS == 1 && p.Gateways == 1
	base := single && basic && p.OSDs == 2 && p.TotalPGs == 9
	validation := skip && p.OSDs == 3 && p.TotalPGs == 17
	diskMON := !p.MonitorVolumes && p.PerMonitorMiB == 0
	local := diskMON && !p.OSDVolume && p.SharedTmpfsMiB == 0 && p.PerOSDMiB == 0
	if p.Store == ceph.OSDMemStore {
		return !desktop && local && noServices && ((base && p.BlockMiB == 128) || (single && basic && validation && p.BlockMiB == 192))
	}
	if p.Store != ceph.OSDBlueStore {
		return false
	}
	if local && single && skip {
		if service {
			return (p.OSDs == 4 && p.TotalPGs == 81 && p.StandbyMDS == 1 && p.BlockMiB == 1024) ||
				(!desktop && p.OSDs == 3 && p.TotalPGs == 65 && p.StandbyMDS == 0 && p.BlockMiB == 768)
		}
		if !desktop && noServices && basic && p.OSDs == 4 && (p.TotalPGs == 9 || p.TotalPGs == 33) && p.BlockMiB == 1024 {
			return true
		}
	}
	if !noServices {
		return false
	}
	if diskMON && basic && !p.OSDVolume && p.SharedTmpfsMiB == 3072 && p.PerOSDMiB == 0 {
		if validation && p.BlockMiB == 768 {
			return single || (!desktop && p.Clusters == 2)
		}
		return single && p.TotalPGs == 9 && p.BlockMiB == 1024 && ((p.OSDs == 2 && (!desktop || skip)) || (p.OSDs == 3 && !skip))
	}
	if desktop || !single || p.SharedTmpfsMiB != 0 {
		return false
	}
	calibration := base && p.BlockMiB == 1024
	heldOut := validation && p.BlockMiB == 768
	if p.OSDVolume && p.MonitorVolumes && p.PerMonitorMiB == 0 && p.PerOSDMiB == 0 {
		return calibration || (heldOut && p.Monitors == 1 && p.Managers == 2)
	}
	if !p.OSDVolume && !p.MonitorVolumes && p.PerMonitorMiB == 128 && p.PerOSDMiB == 1280 {
		return calibration || (heldOut && p.Monitors == 3 && p.Managers == 1)
	}
	return local && calibration
}
