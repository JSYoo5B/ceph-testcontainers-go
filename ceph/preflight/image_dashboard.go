package preflight

import (
	"context"
	"errors"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrimage"
	"github.com/testcontainers/testcontainers-go"
)

// dashboardImageRun records the native fixture's daemons. Fixture termination
// also owns its bridge, run volume and temporary MGR version probe, including
// a version probe whose immediate removal failed.
type dashboardImageRun struct {
	mu      sync.Mutex
	helpers []HelperRun
	image   string
	imageID string
}

func (r *dashboardImageRun) options() testcontainers.ContainerCustomizer {
	return testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
		PostCreates: []testcontainers.ContainerHook{func(ctx context.Context, ctr testcontainers.Container) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.helpers = append(r.helpers, HelperRun{Name: "dashboard.container", ContainerID: ctr.GetContainerID()})
			if inspect, err := ctr.Inspect(ctx); err == nil && inspect != nil && inspect.Config != nil && inspect.Config.Image == r.image {
				r.imageID = inspect.Image
			}
			return nil
		}},
		PostStarts: []testcontainers.ContainerHook{func(_ context.Context, ctr testcontainers.Container) error {
			r.update(ctr.GetContainerID(), func(run *HelperRun) { run.Started = true })
			return nil
		}},
		PostTerminates: []testcontainers.ContainerHook{func(_ context.Context, ctr testcontainers.Container) error {
			r.update(ctr.GetContainerID(), func(run *HelperRun) { run.Released = true })
			return nil
		}},
	})
}

func (r *dashboardImageRun) update(id string, change func(*HelperRun)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.helpers {
		if r.helpers[i].ContainerID == id {
			change(&r.helpers[i])
			return
		}
	}
}

// observeDashboardImage uses native module metadata, exactly as Dashboard
// does. A mgr-modules image need not contain ceph-mon, so the caller supplies
// the bootstrap image separately. No OSD, client or service is provisioned.
func observeDashboardImage(ctx context.Context, request ImageRequest, result *ImageResult, report *ImageReport) []error {
	const guidance = "use an MGR image with a runnable dashboard module and a matching essential bootstrap image"
	for _, image := range []string{request.BootstrapImage, request.Image} {
		if err := provide(ctx, image); err != nil {
			imageSet(result, CheckKeyImageDashboard, StateUnknown, "", "the engine could not provide the Dashboard probe images", guidance)
			return []error{cause(ctx, err, ceph.ErrImageCapability, "provide the Dashboard probe images")}
		}
	}
	run := &dashboardImageRun{image: request.Image}
	cluster, startErr := ceph.Run(ctx, "",
		ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: request.BootstrapImage, MGR: request.Image})),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithManagerCount(1)),
		ceph.WithStartupTimeout(operationTimeout), ownerLabels(), run.options())
	var errs []error
	if startErr != nil {
		// A missing bootstrap tool, version mismatch or startup failure does
		// not establish that the subject MGR image lacks Dashboard.
		imageSet(result, CheckKeyImageDashboard, StateUnknown, "", "the native Dashboard probe fixture did not start", guidance)
		errs = append(errs, cause(ctx, startErr, ceph.ErrNativeFailure, "start the native Dashboard probe fixture"))
	} else {
		observer, err := ceph.Observe(cluster)
		if err == nil {
			err = mgrimage.CheckDashboard(ctx, observer)
		}
		switch {
		case err == nil:
			imageSet(result, CheckKeyImageDashboard, StateObserved, "", "", "")
		case errors.Is(err, ceph.ErrImageCapability):
			imageSet(result, CheckKeyImageDashboard, StateUnavailable, KindImage, "the native MGR does not advertise a runnable dashboard module", guidance)
		default:
			imageSet(result, CheckKeyImageDashboard, StateUnknown, "", "the native Dashboard module lookup did not complete", guidance)
			errs = append(errs, cause(ctx, err, ceph.ErrNativeFailure, "read native Dashboard module metadata"))
		}
	}
	// Terminate a partially started fixture too. It retains ownership of its
	// network, run volume and every daemon even when Run returns an error.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	lifetime := HelperRun{Name: "dashboard.cluster", Started: startErr == nil, Released: cluster == nil}
	if cluster != nil {
		// Generic Run customizers apply to the first MON; MGRs use the
		// fixture's own daemon recipes. Read the owned MGR descriptors before
		// termination, also after an interrupted or partial startup.
		if managers, err := cluster.Managers(cleanupCtx); err == nil {
			for _, manager := range managers {
				if manager.Container == nil {
					continue
				}
				helper := HelperRun{Name: "dashboard.mgr", ContainerID: manager.GetContainerID()}
				if inspect, err := manager.Inspect(cleanupCtx); err == nil && inspect != nil {
					run.imageID = inspect.Image
					helper.Started = inspect.State != nil && inspect.State.Running
				}
				run.helpers = append(run.helpers, helper)
			}
		}
		if err := cluster.Terminate(cleanupCtx); err != nil {
			lifetime.Cleanup = "the removal of the Dashboard probe fixture was not confirmed"
			errs = append(errs, failure(ceph.ErrEnvironmentUnavailable, "remove the Dashboard probe fixture: removal was not confirmed"))
		} else {
			lifetime.Released = true
		}
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	result.ImageID = run.imageID
	for i := range run.helpers {
		if lifetime.Released {
			run.helpers[i].Released = true
		} else if !run.helpers[i].Released {
			run.helpers[i].Cleanup = "the removal of the Dashboard probe container was not confirmed"
		}
	}
	report.Helpers = append(report.Helpers, lifetime)
	report.Helpers = append(report.Helpers, run.helpers...)
	return errs
}
