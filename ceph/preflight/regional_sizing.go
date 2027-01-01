package preflight

import (
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/testcontainers/testcontainers-go"
)

// RBDPlan supplies rbd.Run options with an explicit split image set and
// empty Run image. Leave Destination nil and MirrorImage empty for one
// cluster. For a pair, MirrorImage is the rbd-aux image for mirror.Run.
// Idle confirms sequential setup, clean pools and no client workload.
// A pair also requires one default image-scope snapshot receiver, no
// additional clients and no images enrolled.
type RBDPlan struct {
	Architecture        string
	Source, Destination []testcontainers.ContainerCustomizer
	MirrorImage         string
	Idle                bool
}

// RBDSizingReport compares sampled resident and startup allowances in
// MiB. Peak includes resident costs. Disk reserves full blocks throughout.
// Unsupported explains why no estimate is available. MeasuredRelease is the
// Ceph patch that was measured, as in SizingReport.
type RBDSizingReport struct {
	Unsupported          string
	MeasuredRelease      string
	Resident, Peak, Disk ResourceEstimate
}

// EstimateRBDResources sizes a plain control, a regional cluster or a
// regional replication pair on one Linux engine. It prepares options as
// EstimateStartup does. Both accept the same plain rbd.Run options
// with Tentacle split images and skipped calibration. Use this joint sample
// for idle resident memory including the reaper and the peak including setup.
// Use EstimateStartup for a short workload with separate daemon, toolkit,
// cache, kernel and reaper allowances. Both reserve full local blocks.
//
//purpose:construction
func EstimateRBDResources(p RBDPlan, b ResourceBudget) RBDSizingReport {
	if p.Architecture != "amd64" || !p.Idle {
		return RBDSizingReport{Unsupported: "requires Linux amd64 and the idle RBD workload"}
	}
	src, reason := rbdSample(p.Source, 2)
	if reason != "" {
		return RBDSizingReport{Unsupported: "source: " + reason}
	}
	// Per-engine reaper and whole-shape allowances rounded above the
	// calibration observations in the preflight guide.
	resident, setup, disk := int64(176), int64(256), int64(2688)
	shape := "plain RBD"
	if src.Regional {
		shape = "regional RBD"
		resident, setup = 192, 272
	}
	if p.Destination != nil || p.MirrorImage != "" {
		mirror := "ghcr.io/jsyoo5b/ceph-testcontainers-rbd-aux:official-" + src.Release
		if !src.Regional || p.MirrorImage != mirror {
			return RBDSizingReport{Unsupported: "requires two regional clusters and " + mirror}
		}
		dst, reason := rbdSample(p.Destination, 3)
		if reason != "" {
			return RBDSizingReport{Unsupported: "destination: " + reason}
		}
		if dst.Release != src.Release {
			return RBDSizingReport{Unsupported: "source runs Ceph " + src.Release + " and destination " + dst.Release + "; the pair was measured on one release"}
		}
		if !dst.Regional {
			return RBDSizingReport{Unsupported: "unmeasured plain destination"}
		}
		shape = "regional RBD pair with receiver"
		resident, setup, disk = 432, 384, 6400
	}
	memory := func(peak bool) ResourceEstimate {
		parts := map[string]int64{shape: resident}
		if peak {
			parts["setup headroom"] = setup
		}
		return compareResources(parts, 1, 16, b.FreeMemoryMiB, b.MemoryLimitMiB, b.ReservedMemoryMiB, new(int64))
	}
	sizing, _ := qualified.SizingOf(src.Release)
	return RBDSizingReport{MeasuredRelease: sizing.Measured, Resident: memory(false), Peak: memory(true), Disk: compareResources(map[string]int64{shape: disk}, 1, 0, b.FreeDiskMiB, b.DiskLimitMiB, b.ReservedDiskMiB, b.MissingImagesMiB)}
}

func rbdSample(opts []testcontainers.ContainerCustomizer, osds int) (fixturesize.Snapshot, string) {
	s, reason := fixturesize.Resolve("", append(slices.Clone(opts), fixturesize.RBD()))
	if reason != "" {
		return s, reason
	}
	sizing, ok := qualified.SizingOf(s.Release)
	switch {
	case !ok:
		return s, unsizedRelease(s.Release)
	case !sizing.IdleRBD:
		return s, "the idle RBD samples do not cover Ceph " + s.Release + "; they cover " + qualified.SizedText(func(s qualified.Sizing) bool { return s.IdleRBD })
	case s.Regional && s.ZoneHelper != fault.NetemHelperImage:
		return s, "requires the zone helper fault.NetemHelperImage"
	case !s.RBDPool:
		return s, "requires the default RBD pool"
	case s.Monitors != 1:
		return s, "requires one monitor"
	case s.Managers != 1:
		return s, "requires one manager"
	case s.OSDs != osds:
		return s, "unmeasured OSD count"
	case s.PGs != 9:
		return s, "requires nine PGs"
	case s.Store != string(ceph.OSDBlueStore):
		return s, "requires BlueStore"
	case s.Benchmark != string(ceph.OSDBenchmarkSkip):
		return s, "requires skipped calibration"
	case s.Block != 1<<30:
		return s, "requires 1 GiB blocks"
	case s.MonitorVolumes || s.PerMonitor != 0:
		return s, "requires local monitor storage"
	case s.OSDVolume || s.Shared != 0 || s.PerOSD != 0:
		return s, "requires local OSD storage"
	}
	return s, ""
}
