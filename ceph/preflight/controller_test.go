package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
)

// TestControllerProbeClassificationAndCleanup covers the probe replies that
// the I/O and memory controller checks classify, each with its own snapshot.
func TestControllerProbeClassificationAndCleanup(t *testing.T) {
	ioSnapshot, err := json.Marshal(iolimit.Snapshot{Identity: cgrouplimit.Identity{PID: 1, Inode: 2}, Device: "8:0", Limits: map[string]string{"rbps": "max", "wbps": "max", "riops": "max", "wiops": "max"}})
	if err != nil {
		t.Fatal(err)
	}
	memorySnapshot, err := json.Marshal(memorylimit.Snapshot{PageSize: 4096, Identity: cgrouplimit.Identity{PID: 1, Start: "1", Path: "/docker/owned", Inode: 2}, Swap: "max", Events: map[string]uint64{"high": 0, "max": 0, "oom": 0, "oom_kill": 0}, Limits: map[string]string{"memory.high": "max", "memory.max": "max"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, controller := range []struct {
		name       string
		capability Capability
		key        CheckKey
		observe    func(context.Context, prober, string, *Report) []error
		observed   []byte
		missing    string
	}{
		{"io", CapabilityIOLimit, CheckKeyIOLimitController, observeIOLimit, ioSnapshot, `{"unavailable":"the target has no io.max controller"}`},
		{"memory", CapabilityMemoryLimit, CheckKeyMemoryController, observeMemoryLimit, memorySnapshot, `{"unavailable":"the target has no memory.high/max controller"}`},
	} {
		for _, tc := range []struct {
			name      string
			data      []byte
			probeErr  error
			want      State
			wantError error
		}{
			{"observed", controller.observed, nil, StateObserved, nil},
			{"missing controller", []byte(controller.missing), nil, StateUnavailable, nil},
			{"denied", []byte(`{"unavailable":"the engine denies access to the target cgroup"}`), nil, StateUnavailable, nil},
			{"read failure", []byte(`{"error":"read failed"}`), nil, StateUnknown, ceph.ErrNativeFailure},
			{"malformed", []byte("{}"), nil, StateUnknown, ceph.ErrNativeFailure},
			{"image failure", nil, errors.New("missing python"), StateUnknown, ceph.ErrNativeFailure},
			{"cancelled", nil, context.Canceled, StateUnknown, context.Canceled},
		} {
			t.Run(controller.name+"/"+tc.name, func(t *testing.T) {
				helper := &testContainer{id: "owned", run: func(context.Context, []string) (supervised.Report, error) {
					return supervised.Report{Stdout: tc.data}, tc.probeErr
				}}
				probes := &testProbes{starts: []testStart{{ctr: helper}}}
				report := &Report{Checks: plan([]Capability{controller.capability})}
				err := errors.Join(controller.observe(t.Context(), probes, "fixture", report)...)
				check, _ := report.Lookup(controller.key)
				if (err == nil) != (tc.wantError == nil) || (tc.wantError != nil && !errors.Is(err, tc.wantError)) || check.State != tc.want || check.Source != SourceHelperProbe || helper.terminated != 1 || !report.Helpers[0].Released {
					t.Fatalf("check=%+v error=%v helper=%+v", check, err, report.Helpers)
				}
				if (check.State == StateUnavailable) != (check.Kind == KindEnvironment) {
					t.Fatalf("kind %q for state %s", check.Kind, check.State)
				}
			})
		}
	}
}

// TestControllerProbeStartAndCleanupFailures covers the helper start and
// removal paths that the I/O and memory controller checks share.
func TestControllerProbeStartAndCleanupFailures(t *testing.T) {
	for _, controller := range []struct {
		name       string
		capability Capability
		key        CheckKey
		helper     string
		observe    func(context.Context, prober, string, *Report) []error
	}{
		{"io", CapabilityIOLimit, CheckKeyIOLimitController, "io.helper", observeIOLimit},
		{"memory", CapabilityMemoryLimit, CheckKeyMemoryController, "memory.helper", observeMemoryLimit},
	} {
		t.Run(controller.name+"/start refused", func(t *testing.T) {
			probes := &testProbes{starts: []testStart{{err: errdefs.ErrPermissionDenied.WithMessage("privileged refused")}}}
			report := &Report{Checks: plan([]Capability{controller.capability})}
			err := errors.Join(controller.observe(t.Context(), probes, "fixture", report)...)
			check, _ := report.Lookup(controller.key)
			if err != nil || check.State != StateUnavailable || check.Kind != KindEnvironment || check.Source != SourceHelperStart {
				t.Fatalf("check=%+v error=%v", check, err)
			}
			if run := report.Helpers[0]; run.Name != controller.helper || run.Started || !run.Released {
				t.Fatalf("helper=%+v", run)
			}
		})
		t.Run(controller.name+"/start failed", func(t *testing.T) {
			helper := &testContainer{id: "partial"}
			probes := &testProbes{starts: []testStart{{ctr: helper, err: errors.New("start failed")}}}
			report := &Report{Checks: plan([]Capability{controller.capability})}
			err := errors.Join(controller.observe(t.Context(), probes, "fixture", report)...)
			check, _ := report.Lookup(controller.key)
			if !errors.Is(err, ceph.ErrEnvironmentUnavailable) || check.State != StateUnknown || check.Source != SourceHelperStart {
				t.Fatalf("check=%+v error=%v", check, err)
			}
			if run := report.Helpers[0]; run.ContainerID != "partial" || run.Started || !run.Released || helper.terminated != 1 {
				t.Fatalf("helper=%+v terminated=%d", run, helper.terminated)
			}
		})
		t.Run(controller.name+"/cleanup after probe failure", func(t *testing.T) {
			helper := &testContainer{id: "owned", terminateErr: errors.New("removal failed"), run: func(context.Context, []string) (supervised.Report, error) {
				return supervised.Report{ExitCode: 1}, nil
			}}
			probes := &testProbes{starts: []testStart{{ctr: helper}}}
			report := &Report{Checks: plan([]Capability{controller.capability})}
			errs := controller.observe(t.Context(), probes, "fixture", report)
			check, _ := report.Lookup(controller.key)
			if len(errs) != 2 || !errors.Is(errs[0], ceph.ErrNativeFailure) || !errors.Is(errs[1], ceph.ErrEnvironmentUnavailable) || check.State != StateUnknown {
				t.Fatalf("check=%+v errors=%v", check, errs)
			}
			if run := report.Helpers[0]; helper.terminated != 1 || !run.Started || run.Released || run.Cleanup == "" {
				t.Fatalf("helper=%+v terminated=%d", run, helper.terminated)
			}
		})
	}
}
