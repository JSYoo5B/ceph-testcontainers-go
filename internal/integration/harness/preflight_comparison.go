package harness

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/testcontainers/testcontainers-go"
)

// ObservePreflight runs the helper level checks of capabilities before the
// operation that needs them, and returns the comparison of their verdicts
// with that operation's error. The comparison records a disagreement and lets
// the test go on, so that the caller can release what the operation returned
// and handle its error.
func ObservePreflight(t *testing.T, ctx context.Context, images preflight.Images, capabilities ...preflight.Capability) func(operation error) {
	t.Helper()
	report, err := preflight.Observe(ctx, preflight.Request{Capabilities: capabilities, Level: preflight.LevelHelper, Images: images})
	if err != nil {
		t.Fatalf("preflight of %v: %v\n%s", capabilities, err, report)
	}
	for _, helper := range report.Helpers {
		if !helper.Released {
			t.Fatalf("preflight of %v left %+v", capabilities, helper)
		}
	}
	return func(operation error) {
		t.Helper()
		if err := comparePreflight(report, capabilities, operation); err != nil {
			t.Errorf("%v\n%s", err, report)
			return
		}
		t.Logf("PREFLIGHT_COMPARISON capabilities=%v operation_error=%v", capabilities, operation)
	}
}

// comparePreflight returns an error unless the operation succeeded after
// every capability was observed, or failed with
// ceph.ErrEnvironmentUnavailable after one was unavailable.
func comparePreflight(report *preflight.Report, capabilities []preflight.Capability, operation error) error {
	unavailable := false
	for _, capability := range capabilities {
		switch verdict := report.Verdict(capability); verdict {
		case preflight.StateObserved:
		case preflight.StateUnavailable:
			unavailable = true
		default:
			return fmt.Errorf("preflight left %s %s", capability, verdict)
		}
	}
	switch {
	case unavailable && !errors.Is(operation, ceph.ErrEnvironmentUnavailable):
		return fmt.Errorf("preflight found %v unavailable, but the operation returned %v, not ceph.ErrEnvironmentUnavailable", capabilities, operation)
	case !unavailable && operation != nil:
		return fmt.Errorf("preflight observed %v, but the operation failed: %w", capabilities, operation)
	}
	return nil
}

// RunAfterPreflight is run with the preflight of capabilities before it and
// the comparison after it.
func RunAfterPreflight(t *testing.T, run ClusterRun, images preflight.Images, capabilities ...preflight.Capability) ClusterRun {
	return func(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, error) {
		t.Helper()
		compare := ObservePreflight(t, ctx, images, capabilities...)
		cluster, err := run(ctx, img, opts...)
		compare(err)
		return cluster, err
	}
}
