package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
)

func observeIOLimit(ctx context.Context, probes prober, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	err := runIOLimit(ctx, probes, r, image, report)
	return append([]error{err}, r.release(ctx, from)...)
}

func runIOLimit(ctx context.Context, probes prober, r *resources, image string, report *Report) error {
	const guidance = "allow a privileged root helper with host PID and cgroup namespaces and cgroup v2 io.max; use a Ceph image with Python 3 and sleep"
	helper, err := r.container(ctx, probes, "io.helper", image, iolimit.HelperOptions()...)
	if err != nil {
		return startFailed(ctx, err, report, CheckKeyIOLimitController, refused, guidance, guidance)
	}
	result, err := helper.Run(ctx, "I/O controller probe", iolimit.ProbeCommand(helper.ID())...)
	if err != nil || commandFailed(result) || result.ExitCode != 0 {
		return probeFailed(ctx, errors.Join(err, errors.New("the I/O controller probe did not complete")), report, CheckKeyIOLimitController, guidance)
	}
	_, err = iolimit.Parse(result.Stdout)
	switch {
	case errors.Is(err, ceph.ErrEnvironmentUnavailable):
		report.set(CheckKeyIOLimitController, StateUnavailable, KindEnvironment, SourceHelperProbe, "the operation's I/O controller prerequisites are unavailable", guidance)
		return nil
	case err != nil:
		return probeFailed(ctx, err, report, CheckKeyIOLimitController, guidance)
	default:
		report.set(CheckKeyIOLimitController, StateObserved, "", SourceHelperProbe, "", "")
		return nil
	}
}
