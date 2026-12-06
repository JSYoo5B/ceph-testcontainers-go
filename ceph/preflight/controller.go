package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// controllerProbe is what one cgroup controller check passes to
// observeController: its helper, the probe command and parser of the
// operation it stands for, and its report text.
type controllerProbe struct {
	key         CheckKey
	helper      string
	options     []testcontainers.ContainerCustomizer
	command     func(helperID string) []string
	label       string
	parse       func([]byte) error
	unavailable string
	guidance    string
}

// observeController starts the helper of p, runs its probe, classifies the
// reply under p.key and removes the helper, also when the probe failed.
func observeController(ctx context.Context, probes prober, image string, report *Report, p controllerProbe) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	err := runController(ctx, probes, r, image, report, p)
	return append([]error{err}, r.release(ctx, from)...)
}

func runController(ctx context.Context, probes prober, r *resources, image string, report *Report, p controllerProbe) error {
	helper, err := r.container(ctx, probes, p.helper, image, p.options...)
	if err != nil {
		return startFailed(ctx, err, report, p.key, refused, p.guidance, p.guidance)
	}
	result, err := helper.Run(ctx, p.label, p.command(helper.ID())...)
	if err != nil || commandFailed(result) || result.ExitCode != 0 {
		return probeFailed(ctx, errors.Join(err, errors.New("the "+p.label+" did not complete")), report, p.key, p.guidance)
	}
	err = p.parse(result.Stdout)
	switch {
	case errors.Is(err, ceph.ErrEnvironmentUnavailable):
		report.set(p.key, StateUnavailable, KindEnvironment, SourceHelperProbe, p.unavailable, p.guidance)
		return nil
	case err != nil:
		return probeFailed(ctx, err, report, p.key, p.guidance)
	default:
		report.set(p.key, StateObserved, "", SourceHelperProbe, "", "")
		return nil
	}
}
