package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cpulimit"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

const (
	cpuCgroupGuidance     = "use an engine with cgroup v2; on Docker Desktop and WSL 2 this is the default of current releases"
	cpuQuotaGuidance      = "use an engine whose kernel has CFS bandwidth control and whose cgroup delegates the cpu controller to containers"
	cpuControllerGuidance = "delegate the cpu controller to the engine's containers; a rootless engine needs cpu delegation from systemd"
	cpuImageGuidance      = "use a Ceph image as Images.Ceph; the probe needs sleep and cat"
)

// cpuProbeLimit is the CPU limit of the probe container: half a CPU, which
// the kernel shows as a cpu.max of 50000 in 100000 microseconds.
const cpuProbeLimit = 500_000_000

var cpuProbeMax = cpulimit.Max{Quota: 50_000, Period: 100_000}

// cpuEngine concludes the engine checks of CapabilityCPULimit from the
// engine information, by the rules that fault.ApplyCPULimit applies to it.
func cpuEngine(report *Report) {
	if err := cpulimit.CgroupRefusal(report.Engine.CgroupVersion); err != nil {
		report.set(CheckKeyCPUCgroupV2, StateUnavailable, KindEnvironment, SourceEngineInfo, "the engine does not report cgroup v2", cpuCgroupGuidance)
	} else {
		report.set(CheckKeyCPUCgroupV2, StateObserved, "", SourceEngineInfo, "", "")
	}
	if quota := report.Engine.CPUCFSQuota; quota == nil {
		report.set(CheckKeyCPUCFSQuota, StateUnknown, "", SourceEngineInfo, "the engine information has no CFS bandwidth fact", "")
	} else if err := cpulimit.QuotaRefusal(*quota); err != nil {
		report.set(CheckKeyCPUCFSQuota, StateUnavailable, KindEnvironment, SourceEngineInfo, "the engine reports no CFS bandwidth control", cpuQuotaGuidance)
	} else {
		report.set(CheckKeyCPUCFSQuota, StateObserved, "", SourceEngineInfo, "", "")
	}
}

// cpuState maps the reading of a CPU-limited container's cgroup files onto
// the controller check by cpulimit.Parse, the decoding of
// fault.ApplyCPULimit: a container outside a cgroup namespace of its own,
// unreadable files and a cpu.stat without the bandwidth statistics are
// unavailable, like the operation's ceph.ErrEnvironmentUnavailable; a
// cpu.max that does not show the container's limit and any other output are
// unknown.
func cpuState(data []byte, readErr error) (State, Kind) {
	if readErr != nil {
		if errors.Is(readErr, ceph.ErrEnvironmentUnavailable) {
			return StateUnavailable, KindEnvironment
		}
		return StateUnknown, ""
	}
	max, _, err := cpulimit.Parse(data)
	switch {
	case errors.Is(err, ceph.ErrEnvironmentUnavailable):
		return StateUnavailable, KindEnvironment
	case err != nil || max != cpuProbeMax:
		return StateUnknown, ""
	}
	return StateObserved, ""
}

// observeCPU starts an idle container with a CPU limit and reads its cgroup
// files as fault.ApplyCPULimit reads its target's.
func observeCPU(ctx context.Context, probes prober, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	errs := runCPU(ctx, probes, r, image, report)
	return append(errs, r.release(ctx, from)...)
}

func runCPU(ctx context.Context, probes prober, r *resources, image string, report *Report) []error {
	helper, err := r.container(ctx, probes, "cpu.helper", image, ceph.WithIdleEntrypoint(),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) { host.NanoCPUs = cpuProbeLimit }))
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyCPUController, refused, cpuControllerGuidance, cpuImageGuidance)}
	}
	// cpulimit.Read takes any end of cat for unreadable files, so first
	// establish that the image runs cat at all.
	if result, err := helper.Exec(ctx, "cat", "/dev/null"); err != nil || result.ExitCode != 0 {
		if err == nil && (result.ExitCode == 126 || result.ExitCode == 127) {
			return []error{imageFailed(report, CheckKeyCPUController, cpuImageGuidance)}
		}
		if err == nil {
			err = errors.New("cat /dev/null failed")
		}
		return []error{probeFailed(ctx, err, report, CheckKeyCPUController, "")}
	}
	data, err := helper.CPUFiles(ctx)
	if err != nil && !errors.Is(err, ceph.ErrEnvironmentUnavailable) {
		return []error{probeFailed(ctx, err, report, CheckKeyCPUController, cpuImageGuidance)}
	}
	switch state, kind := cpuState(data, err); state {
	case StateObserved:
		report.set(CheckKeyCPUController, state, "", SourceHelperProbe, "", "")
	case StateUnavailable:
		report.set(CheckKeyCPUController, state, kind, SourceHelperProbe, "the container has no cgroup v2 namespace of its own with the cpu controller", cpuControllerGuidance)
	default:
		report.set(CheckKeyCPUController, StateUnknown, "", SourceHelperProbe, "cpu.max did not show the container's CPU limit", "")
		return []error{failure(ceph.ErrNativeFailure, "the CPU limit probe was inconclusive")}
	}
	return nil
}
