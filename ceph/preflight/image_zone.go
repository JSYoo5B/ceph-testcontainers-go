package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/imageexec"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/zoneimage"
	"github.com/testcontainers/testcontainers-go"
)

// observeZoneImage uses both operation users: the router preserves the image
// user, while the route agent runs as root. Neither probe changes a route.
func (c checker) observeZoneImage(ctx context.Context, request ImageRequest, result *ImageResult, report *ImageReport) []error {
	lifetime := &Report{}
	r := &resources{report: lifetime}
	var errs []error
	state := StateObserved
	for _, role := range []zoneimage.Role{zoneimage.Router, zoneimage.Agent} {
		confinement := c.runChecks().ZoneRouter()
		if role == zoneimage.Agent {
			confinement = c.runChecks().ZoneAgent("none")
		}
		helper, err := r.container(ctx, c.prober(), "image.zone."+string(role), request.Image,
			ceph.WithIdleEntrypoint(), testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error { req.NetworkMode = "none"; return nil }), confinement)
		partial := ImageResult{Checks: []Check{{Key: CheckKeyImageZoneTools}}}
		if err != nil {
			var pull *pullError
			if !interrupted(ctx, err) && !errors.As(err, &pull) && imageexec.MissingExecutable(err) {
				imageAll(&partial, StateUnavailable, KindImage, "the image cannot execute the operation's entrypoint")
			} else {
				imageAll(&partial, StateUnknown, "", "the engine could not provide or start the image probe")
				errs = append(errs, cause(ctx, err, ceph.ErrNativeFailure, "start the zone image probe"))
			}
			partial.Checks[0].Source = SourceHelperStart
		} else {
			if identity, ok := helper.(imageIdentity); ok && result.ImageID == "" {
				result.ImageID = identity.ImageID(ctx)
			}
			run, probeErr := helper.Exec(ctx, zoneimage.Argv(role)...)
			if probeErr != nil && !interrupted(ctx, probeErr) && imageexec.MissingExecutable(probeErr) {
				probeErr = ceph.ErrImageCapability
			}
			if probeErr == nil {
				if commandFailed(run) {
					probeErr = errors.New("zone image command incomplete")
				} else {
					probeErr = zoneimage.Check(role, run.ExitCode, run.Stdout)
				}
			}
			if start, ok := helper.(imageStartFailure); probeErr != nil && !interrupted(ctx, probeErr) && ok && start.ImageStartFailure(ctx) {
				probeErr = ceph.ErrImageCapability
			}
			errs = append(errs, imageOutcome(ctx, &partial, CheckKeyImageZoneTools, probeErr))
		}
		observed := partial.Verdict()
		if observed == StateUnavailable || state != StateUnavailable && observed != StateObserved {
			state = observed
			result.Checks[0] = partial.Checks[0]
		}
	}
	if state == StateObserved {
		imageSet(result, CheckKeyImageZoneTools, StateObserved, "", "", "")
	}
	errs = append(errs, r.release(ctx, 0)...)
	report.Helpers = append(report.Helpers, lifetime.Helpers...)
	return errs
}
