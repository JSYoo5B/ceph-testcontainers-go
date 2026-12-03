package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
)

func observeMemoryLimit(ctx context.Context, probes prober, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	err := runMemoryLimit(ctx, probes, r, image, report)
	return append([]error{err}, r.release(ctx, from)...)
}

func runMemoryLimit(ctx context.Context, probes prober, r *resources, image string, report *Report) error {
	const guidance = "allow a privileged root helper with host PID and cgroup namespaces and cgroup v2 memory.high/max; use a Ceph image with Python 3 and sleep"
	helper, err := r.container(ctx, probes, "memory.helper", image, memorylimit.HelperOptions()...)
	if err != nil {
		return startFailed(ctx, err, report, CheckKeyMemoryController, refused, guidance, guidance)
	}
	result, err := helper.Run(ctx, "memory controller probe", memorylimit.ProbeCommand(helper.ID())...)
	if err != nil || commandFailed(result) || result.ExitCode != 0 {
		return probeFailed(ctx, errors.Join(err, errors.New("the memory controller probe did not complete")), report, CheckKeyMemoryController, guidance)
	}
	_, err = memorylimit.Parse(result.Stdout)
	switch {
	case errors.Is(err, ceph.ErrEnvironmentUnavailable):
		report.set(CheckKeyMemoryController, StateUnavailable, KindEnvironment, SourceHelperProbe, "the operation's memory controller prerequisites are unavailable", guidance)
		return nil
	case err != nil:
		return probeFailed(ctx, err, report, CheckKeyMemoryController, guidance)
	default:
		report.set(CheckKeyMemoryController, StateObserved, "", SourceHelperProbe, "", "")
		return nil
	}
}
