package preflight

import (
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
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
// Unsupported explains why no estimate is available.
type RBDSizingReport struct {
	Unsupported          string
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
		if !src.Regional || p.MirrorImage != "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-rbd-aux" {
			return RBDSizingReport{Unsupported: "requires two regional clusters and Tentacle split rbd-aux"}
		}
		dst, reason := rbdSample(p.Destination, 3)
		if reason != "" {
			return RBDSizingReport{Unsupported: "destination: " + reason}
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
	return RBDSizingReport{Resident: memory(false), Peak: memory(true), Disk: compareResources(map[string]int64{shape: disk}, 1, 0, b.FreeDiskMiB, b.DiskLimitMiB, b.ReservedDiskMiB, b.MissingImagesMiB)}
}

func rbdSample(opts []testcontainers.ContainerCustomizer, osds int) (fixturesize.Snapshot, string) {
	s, reason := fixturesize.Resolve("", append(slices.Clone(opts), fixturesize.RBD()))
	if reason != "" {
		return s, reason
	}
	switch {
	case s.Release != "20.2.5":
		return s, "requires release 20.2.5"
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
