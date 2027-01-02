package preflight

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// testDaemon answers the two reads that the Dashboard check makes of a
// daemon container; every other method panics.
type testDaemon struct {
	testcontainers.Container
	id, image, imageID string
}

func (d testDaemon) GetContainerID() string { return d.id }

func (d testDaemon) Inspect(context.Context) (*container.InspectResponse, error) {
	return &container.InspectResponse{ID: d.id, Image: d.imageID, State: &container.State{Running: true}, Config: &container.Config{Image: d.image}}, nil
}

// testDashboard replaces the cluster of the Dashboard check. start runs the
// container hooks that ceph.Run runs for its first MON: created, and started
// unless startErr stops the fixture there.
type testDashboard struct {
	absent                            bool
	startErr, moduleErr, terminateErr error
	managers                          []*ceph.ManagerContainer
	// onStart runs before start returns.
	onStart func()

	started, terminated int
	terminateCtxLive    bool
}

func (d *testDashboard) start(ctx context.Context, _ ImageRequest, hooks testcontainers.ContainerCustomizer) (dashboardFixture, error) {
	d.started++
	if d.onStart != nil {
		d.onStart()
	}
	if d.absent {
		return nil, d.startErr
	}
	var request testcontainers.GenericContainerRequest
	if err := hooks.Customize(&request); err != nil {
		return nil, err
	}
	mon := testDaemon{id: "mon", image: "essential", imageID: "sha256:essential"}
	for _, hook := range request.LifecycleHooks {
		run := hook.PostCreates
		if d.startErr == nil {
			run = slices.Concat(run, hook.PostStarts)
		}
		for _, call := range run {
			if err := call(ctx, mon); err != nil {
				return d, err
			}
		}
	}
	return d, d.startErr
}

func (d *testDashboard) CheckDashboard(context.Context) error { return d.moduleErr }

func (d *testDashboard) Managers(context.Context) ([]*ceph.ManagerContainer, error) {
	return d.managers, nil
}

func (d *testDashboard) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	d.terminated++
	d.terminateCtxLive = ctx.Err() == nil
	return d.terminateErr
}

func checkDashboardImage(ctx context.Context, probes *testProbes, fixture *testDashboard) (*ImageReport, error) {
	return checker{probes: func() prober { return probes }, startDashboard: fixture.start}.checkImages(ctx,
		[]ImageRequest{{Image: "mgr", Contract: ImageContractDashboard, BootstrapImage: "essential"}})
}

// TestDashboardImageOutcomes checks the verdict, the error category and the
// helper entries of each end of the Dashboard image check.
func TestDashboardImageOutcomes(t *testing.T) {
	const (
		clusterCleanup   = "the removal of the Dashboard probe fixture was not confirmed"
		containerCleanup = "the removal of the Dashboard probe container was not confirmed"
	)
	manager := []*ceph.ManagerContainer{{Container: testDaemon{id: "mgr", image: "mgr", imageID: "sha256:mgr"}}}
	complete := []HelperRun{
		{Name: "dashboard.cluster", Started: true, Released: true},
		{Name: "dashboard.container", ContainerID: "mon", Started: true, Released: true},
		{Name: "dashboard.mgr", ContainerID: "mgr", Started: true, Released: true},
	}
	for _, tc := range []struct {
		name       string
		provideErr error
		fixture    testDashboard
		want       State
		wantErrors []error
		imageID    string
		helpers    []HelperRun
	}{
		{
			name: "observed", fixture: testDashboard{managers: manager},
			want: StateObserved, imageID: "sha256:mgr", helpers: complete,
		},
		{
			name: "module missing", fixture: testDashboard{managers: manager, moduleErr: ceph.ErrImageCapability},
			want: StateUnavailable, imageID: "sha256:mgr", helpers: complete,
		},
		{
			name: "module lookup failed", fixture: testDashboard{managers: manager, moduleErr: errors.New("lookup failed")},
			want: StateUnknown, wantErrors: []error{ceph.ErrNativeFailure}, imageID: "sha256:mgr", helpers: complete,
		},
		{
			name: "pull failed", provideErr: &pullError{errors.New("manifest unknown")},
			want: StateUnknown, wantErrors: []error{ceph.ErrImageCapability},
		},
		{
			name: "image access failed", provideErr: &imageEngineError{errors.New("engine unavailable")},
			want: StateUnknown, wantErrors: []error{ceph.ErrEnvironmentUnavailable},
		},
		{
			name: "start failed before any resource", fixture: testDashboard{absent: true, startErr: errors.New("start failed")},
			want: StateUnknown, wantErrors: []error{ceph.ErrNativeFailure},
			helpers: []HelperRun{{Name: "dashboard.cluster", Released: true}},
		},
		{
			name: "start failed with partial resources", fixture: testDashboard{startErr: errors.New("start failed")},
			want: StateUnknown, wantErrors: []error{ceph.ErrNativeFailure},
			helpers: []HelperRun{
				{Name: "dashboard.cluster", Released: true},
				{Name: "dashboard.container", ContainerID: "mon", Released: true},
			},
		},
		{
			name: "removal failed", fixture: testDashboard{managers: manager, terminateErr: errors.New("removal failed")},
			want: StateObserved, wantErrors: []error{ceph.ErrEnvironmentUnavailable}, imageID: "sha256:mgr",
			helpers: []HelperRun{
				{Name: "dashboard.cluster", Started: true, Cleanup: clusterCleanup},
				{Name: "dashboard.container", ContainerID: "mon", Started: true, Cleanup: containerCleanup},
				{Name: "dashboard.mgr", ContainerID: "mgr", Started: true, Cleanup: containerCleanup},
			},
		},
		{
			name: "start and removal failed", fixture: testDashboard{startErr: errors.New("start failed"), terminateErr: errors.New("removal failed")},
			want: StateUnknown, wantErrors: []error{ceph.ErrNativeFailure, ceph.ErrEnvironmentUnavailable},
			helpers: []HelperRun{
				{Name: "dashboard.cluster", Cleanup: clusterCleanup},
				{Name: "dashboard.container", ContainerID: "mon", Cleanup: containerCleanup},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probes, fixture := &testProbes{provideErr: tc.provideErr}, tc.fixture
			report, err := checkDashboardImage(t.Context(), probes, &fixture)
			image := report.Images[0]
			if image.Verdict() != tc.want || image.ImageID != tc.imageID || !slices.Equal(report.Helpers, tc.helpers) {
				t.Fatalf("image=%+v helpers=%+v", image, report.Helpers)
			}
			if (image.Checks[0].Kind == KindImage) != (tc.want == StateUnavailable) {
				t.Fatalf("kind %q for state %s", image.Checks[0].Kind, tc.want)
			}
			for _, kind := range []error{ceph.ErrImageCapability, ceph.ErrEnvironmentUnavailable, ceph.ErrNativeFailure} {
				if errors.Is(err, kind) != slices.Contains(tc.wantErrors, kind) {
					t.Errorf("error %v, want the categories %v", err, tc.wantErrors)
				}
			}
			if tc.provideErr != nil {
				if fixture.started != 0 {
					t.Fatal("the fixture started without its images")
				}
				return
			}
			if !slices.Equal(probes.images, []string{"essential", "mgr"}) {
				t.Fatalf("provided images %v", probes.images)
			}
			if owned := !fixture.absent; (fixture.terminated == 1) != owned {
				t.Fatalf("terminated %d times", fixture.terminated)
			}
		})
	}
}

// A canceled context leaves the check unknown and stays in the error, and
// the partial fixture is still removed, with a live context.
func TestDashboardImageCancellation(t *testing.T) {
	t.Run("pull", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		fixture := &testDashboard{}
		report, err := checkDashboardImage(ctx, &testProbes{provideErr: &pullError{ctx.Err()}}, fixture)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ceph.ErrImageCapability) || report.Images[0].Verdict() != StateUnknown || len(report.Helpers) != 0 || fixture.started != 0 {
			t.Fatalf("report=%+v error=%v", report, err)
		}
	})
	t.Run("start", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		fixture := &testDashboard{startErr: errors.New("interrupted start"), onStart: cancel}
		report, err := checkDashboardImage(ctx, &testProbes{}, fixture)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ceph.ErrNativeFailure) || report.Images[0].Verdict() != StateUnknown {
			t.Fatalf("report=%+v error=%v", report, err)
		}
		if fixture.terminated != 1 || !fixture.terminateCtxLive {
			t.Fatalf("terminated %d times, live context %t", fixture.terminated, fixture.terminateCtxLive)
		}
		for _, helper := range report.Helpers {
			if !helper.Released || helper.Cleanup != "" {
				t.Fatalf("helper %+v", helper)
			}
		}
	})
}
