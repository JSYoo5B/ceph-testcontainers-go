package preflight

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
)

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
