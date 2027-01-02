package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestImageSetSelectionDoesNotFallback(t *testing.T) {
	s, err := (ImageSet{Essential: "core"}).normalized()
	if err != nil || s.Client != "" || s.CephFS != "" || s.RBDAux != "" || s.RGW != "" {
		t.Fatalf("implicit optional fallback: %+v %v", s, err)
	}
	s, err = (ImageSet{All: "complete"}).normalized()
	if err != nil || s.Essential != "complete" || s.Client != "complete" || s.RGW != "complete" || s.RBDAux != "complete" {
		t.Fatalf("all expansion: %+v %v", s, err)
	}
	for _, images := range []ImageSet{{}, {All: "all", Client: "other"}, {Essential: " core"}} {
		if _, err := images.normalized(); err == nil {
			t.Fatalf("accepted ambiguous set: %+v", images)
		}
	}
}

func TestRunWithImageSetAppliesServiceOverridesAfterBaseSet(t *testing.T) {
	for _, role := range []string{"rgw", "cephfs"} {
		for _, selection := range []string{"missing", "replacement", "aggregate"} {
			t.Run(role+"/"+selection, func(t *testing.T) {
				images := ImageSet{Essential: "core", Client: "toolkit"}
				switch selection {
				case "replacement":
					images.RGW, images.CephFS = "old-gateway", "old-mds"
				case "aggregate":
					images = ImageSet{All: "complete"}
				}
				original := images
				effective, err := admit(t, "", WithImageOptions(ImageOptions{}.WithImageSet(images)), roleImageOption(role, "selected-service"))
				wantAdmitted(t, err)
				if effective.imageSet == nil {
					t.Fatal("base image set was not applied")
				}
				selected, runtime := effective.imageSet.RGW, effective.rgwOverride
				if role == "cephfs" {
					selected, runtime = effective.imageSet.CephFS, effective.cephfsOverride
				}
				if selected != "selected-service" || runtime != selected {
					t.Fatalf("service override lost: role=%q runtime=%q", selected, runtime)
				}
				if images != original {
					t.Fatal("caller image set was modified")
				}
			})
		}
	}
}

func TestRADOSInspectionRequiresToolkitInsteadOfCoreFallback(t *testing.T) {
	c := &Container{Container: &monitorLifecycleDaemon{}, settings: options{startupTimeout: time.Second, imageSet: &ImageSet{Essential: "core"}}}
	if _, err := (&Observer{target: c}).PGInconsistencies(t.Context(), "7.0"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("scrub inspection fell back to core: %v", err)
	}
	if _, err := (&Observer{target: c}).ObjectWatchers(t.Context(), "pool", "", "object"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("watcher inspection fell back to core: %v", err)
	}
}

func TestClientExecutorMissingAndClosedDoNotAllocate(t *testing.T) {
	c := &Container{settings: options{imageSet: &ImageSet{Essential: "core"}}}
	if ctr, err := c.ClientContainer(t.Context()); ctr != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("missing client: %v %v", ctr, err)
	}
	c.settings.imageSet.Client = "toolkit"
	c.native.calls.closed = true
	if ctr, err := c.ClientContainer(context.Background()); ctr != nil || !errors.Is(err, errClusterTerminated) {
		t.Fatalf("closed client: %v %v", ctr, err)
	}
}

func TestAggregateClientExecutorUsesCurrentControl(t *testing.T) {
	mon, control := &monitorLifecycleDaemon{}, &monitorLifecycleDaemon{}
	c := &Container{Container: mon}
	if got, err := c.ClientContainer(t.Context()); err != nil || got != mon {
		t.Fatalf("aggregate MON: %v %v", got, err)
	}
	c.controlPlane.handle = control
	if got, err := c.ClientContainer(t.Context()); err != nil || got != control {
		t.Fatalf("aggregate stable CLI: %v %v", got, err)
	}
}

func TestExpandedAllSelectionIsIdempotent(t *testing.T) {
	s, err := (ImageSet{All: "complete"}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.normalized()
	if err != nil || again != s {
		t.Fatalf("expanded all cannot be selected: %+v %v", again, err)
	}
}

func TestSingleImageToolkitReusesCoreWithoutAllocation(t *testing.T) {
	mon := &monitorLifecycleDaemon{}
	c := &Container{Container: mon, settings: options{imageSet: &ImageSet{Essential: "complete", Client: "complete"}}}
	got, err := c.ClientContainer(t.Context())
	if err != nil || got != mon || c.toolkit.client != nil {
		t.Fatalf("unnecessary all-image executor: %v %v", got, err)
	}
}

func TestTerminationCancelsToolkitStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &Container{native: nativeCommands{calls: nativeState{clientStartupCancel: cancel}}}
	c.native.cancelAll()
	select {
	case <-ctx.Done():
	default:
		t.Fatal("startup was left running during termination")
	}
}

// startedToolkit is a toolkit container that answers ceph --version.
type startedToolkit struct{ monitorLifecycleDaemon }

func (*startedToolkit) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	return 0, multiplexed(stdcopy.Stdout, "ceph version 20.2.1 (abc) tentacle (stable)"), nil
}

// toolkitStarts returns the feature client of a cluster whose first start
// fails and leaves partial, which may be nil, and whose second start returns
// next. beforeSecond runs when the second start is requested.
func toolkitStarts(c *Container, partial, next testcontainers.Container, beforeSecond func()) featureClient {
	c.settings = options{imageSet: &ImageSet{Essential: "core", Client: "toolkit"}, startupTimeout: time.Minute}
	c.bootstrap.cephVersion = "20.2.1"
	f := c.featureClient()
	starts := 0
	f.run = func(context.Context, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		starts++
		if starts == 1 {
			return partial, errFirstToolkitStart
		}
		beforeSecond()
		return next, nil
	}
	return f
}

var errFirstToolkitStart = errors.New("first toolkit start failed")

func TestToolkitStartRemovesThePartialContainerAndStartsAgain(t *testing.T) {
	c, partial, next := &Container{}, &monitorLifecycleDaemon{}, &startedToolkit{}
	removedFirst := false
	f := toolkitStarts(c, partial, next, func() { removedFirst = partial.terminations == 1 })
	if _, err := f.startedContainer(t.Context()); !errors.Is(err, errFirstToolkitStart) || c.toolkit.client != partial {
		t.Fatalf("first start: client %v, %v", c.toolkit.client, err)
	}
	got, err := f.startedContainer(t.Context())
	if err != nil || got != next || c.toolkit.client != next {
		t.Fatalf("second start: %v, client %v, %v", got, c.toolkit.client, err)
	}
	if !removedFirst || partial.terminations != 1 || next.terminations != 0 {
		t.Fatalf("partial removed before the second start: %t, removals: partial %d, next %d", removedFirst, partial.terminations, next.terminations)
	}
}

func TestToolkitStartThatLeftNoContainerStartsAgain(t *testing.T) {
	c, next := &Container{}, &startedToolkit{}
	f := toolkitStarts(c, nil, next, func() {})
	if got, err := f.startedContainer(t.Context()); got != nil || !errors.Is(err, errFirstToolkitStart) {
		t.Fatalf("first start: %v, %v", got, err)
	}
	if got, err := f.startedContainer(t.Context()); err != nil || got != next || c.toolkit.client != next {
		t.Fatalf("second start: %v, client %v, %v", got, c.toolkit.client, err)
	}
}

func TestToolkitPublicationWaitHonorsCancellation(t *testing.T) {
	c := &Container{}
	c.toolkit.publishMu.Lock()
	defer c.toolkit.publishMu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.toolkit.snapshot(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("publication ignored canceled caller: %v", err)
	}
}

func TestManualToolkitAttachmentWaitsForMonitorTopology(t *testing.T) {
	c := &Container{settings: options{imageSet: &ImageSet{Essential: "core", Client: "toolkit"}}}
	c.native.calls.close() // A startup that did not wait returns errClusterTerminated.
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if ctr, err := c.ClientContainer(ctx); ctr != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("attachment raced a topology change or ignored its deadline: %v %v", ctr, err)
	}
}

// A role image replaces its role of the image set whichever carrier came first;
// the Run image must be empty or the essential image.
func TestRoleImageReplacesItsRoleInEitherOrder(t *testing.T) {
	for _, role := range []string{"rgw", "cephfs"} {
		for _, serviceFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/serviceFirst=%t", role, serviceFirst), func(t *testing.T) {
				service := roleImageOption(role, "selected-service")
				set := WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: "core", Client: "toolkit", CephFS: "set-mds", RGW: "set-rgw"}))
				opts := []testcontainers.ContainerCustomizer{set, service}
				if serviceFirst {
					opts = []testcontainers.ContainerCustomizer{service, set}
				}
				effective, err := admit(t, "core", opts...)
				wantAdmitted(t, err)
				images := effective.effectiveImages()
				want := ImageSet{Essential: "core", Client: "toolkit", CephFS: "set-mds", RGW: "set-rgw", MGR: "core"}
				if role == "rgw" {
					want.RGW = "selected-service"
				} else {
					want.CephFS = "selected-service"
				}
				if images != want {
					t.Fatalf("effective images = %+v, want %+v", images, want)
				}
				c := &Container{settings: *effective}
				if got := (serviceHooks{}).RGWImage(c); got != want.RGW {
					t.Fatalf("RGWImage = %q, want %q", got, want.RGW)
				}
				if got := (serviceHooks{}).CephFSImage(c); got != want.CephFS {
					t.Fatalf("CephFSImage = %q, want %q", got, want.CephFS)
				}
			})
		}
	}
}

func TestRoleImageWithoutASetKeepsTheRunImageForOtherRoles(t *testing.T) {
	o := options{essentialImage: "all-in-one"}
	if err := roleImageOption("cephfs", "mds-image")(&o); err != nil {
		t.Fatal(err)
	}
	if err := configureImages(&o); err != nil {
		t.Fatal(err)
	}
	want := ImageSet{Essential: "all-in-one", Client: "all-in-one", CephFS: "mds-image", RBDAux: "all-in-one", RGW: "all-in-one", MGR: "all-in-one"}
	if got := o.effectiveImages(); got != want {
		t.Fatalf("effective images = %+v, want %+v", got, want)
	}
}

// roleImageOption selects the image of role, rgw or cephfs, through its own
// ImageOptions carrier.
func roleImageOption(role, image string) Option {
	if role == "rgw" {
		return WithImageOptions(ImageOptions{}.WithRGWImage(image))
	}
	return WithImageOptions(ImageOptions{}.WithCephFSImage(image))
}
