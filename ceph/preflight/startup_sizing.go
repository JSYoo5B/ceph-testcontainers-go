package preflight

import (
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	_ "github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
	_ "github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	_ "github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// StartupPlan supplies the facts missing from one Run call. Package is
// "ceph", "rbd", "cephfs" or "rgw". Clusters counts identical copies on
// one engine (zero selects one). Workload fields follow FixturePlan.
// The defaults of ceph, cephfs and rgw fall outside the measured combinations.
type StartupPlan struct {
	Package, Architecture string
	Clusters              int
	ShortWorkload         bool
	CumulativeWriteMiB    *int
}

// EstimateStartup compares a budget with the effective options of Run,
// including wrapper defaults and config.Decode documents. It performs Run's
// local configuration reads but never invokes container customizers or Docker.
// For the same plain rbd.Run options (Tentacle split images, skipped calibration),
// use this conservative allowance for short workloads including daemon, cache,
// kernel, toolkit and reaper costs. Use EstimateRBDResources for measured idle
// resident memory and the sequential setup peak. Both reserve full local blocks.
// Check Unsupported before using Plan or either margin.
//
//purpose:construction
func EstimateStartup(input StartupPlan, b ResourceBudget, image string, opts ...testcontainers.ContainerCustomizer) SizingReport {
	switch input.Package {
	case "ceph":
	case "rbd":
		opts = append(slices.Clone(opts), fixturesize.RBD())
	case "cephfs":
		opts = append(slices.Clone(opts), fixturesize.CephFS())
	case "rgw":
		opts = append(slices.Clone(opts), fixturesize.RGW())
	default:
		return SizingReport{Budget: b, Unsupported: "unknown Run package"}
	}
	s, reason := fixturesize.Resolve(image, opts)
	if reason != "" {
		return SizingReport{Budget: b, Unsupported: reason}
	}
	if s.Regional {
		return SizingReport{Budget: b, Unsupported: "regional overhead requires the measured RBD profile"}
	}
	const mib = 1 << 20
	for _, v := range []int64{s.Block, s.Shared, s.PerOSD, s.PerMonitor} {
		if v%mib != 0 || int64(int(v/mib)) != v/mib {
			return SizingReport{Budget: b, Unsupported: "storage outside whole MiB range"}
		}
	}
	p := FixturePlan{Release: s.Release, Architecture: input.Architecture, Clusters: input.Clusters,
		ShortWorkload: input.ShortWorkload, CumulativeWriteMiB: input.CumulativeWriteMiB,
		Monitors: s.Monitors,
		Managers: s.Managers, OSDs: s.OSDs, TotalPGs: s.PGs,
		ActiveMDS: s.Active, ReplayMDS: s.Replay,
		StandbyMDS: s.Standby, Gateways: s.Gateways,
		Store: ceph.OSDObjectStore(s.Store), Benchmark: ceph.OSDBenchmarkPolicy(s.Benchmark),
		MonitorVolumes: s.MonitorVolumes, OSDVolume: s.OSDVolume,
		BlockMiB: int(s.Block / mib), SharedTmpfsMiB: int(s.Shared / mib),
		PerOSDMiB: int(s.PerOSD / mib), PerMonitorMiB: int(s.PerMonitor / mib)}
	return EstimateResources(p, b)
}
