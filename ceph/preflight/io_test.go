package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestIOLimitProbeClassificationAndCleanup(t *testing.T) {
	observed, _ := json.Marshal(iolimit.Snapshot{Identity: cgrouplimit.Identity{PID: 1, Inode: 2}, Device: "8:0", Limits: map[string]string{"rbps": "max", "wbps": "max", "riops": "max", "wiops": "max"}})
	for _, tc := range []struct {
		name      string
		data      []byte
		probeErr  error
		want      State
		wantError error
	}{
		{"observed", observed, nil, StateObserved, nil},
		{"missing controller", []byte(`{"unavailable":"the target has no io.max controller"}`), nil, StateUnavailable, nil},
		{"denied", []byte(`{"unavailable":"the engine denies access to the target cgroup"}`), nil, StateUnavailable, nil},
		{"read failure", []byte(`{"error":"read failed"}`), nil, StateUnknown, ceph.ErrNativeFailure},
		{"malformed", []byte("{}"), nil, StateUnknown, ceph.ErrNativeFailure},
		{"image failure", nil, errors.New("missing python"), StateUnknown, ceph.ErrNativeFailure},
		{"cancelled", nil, context.Canceled, StateUnknown, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			helper := &testContainer{id: "owned", run: func(context.Context, []string) (supervised.Report, error) {
				return supervised.Report{Stdout: tc.data}, tc.probeErr
			}}
			probes := &testProbes{starts: []testStart{{ctr: helper}}}
			report := &Report{Checks: plan([]Capability{CapabilityIOLimit})}
			err := errors.Join(observeIOLimit(t.Context(), probes, "fixture", report)...)
			check, _ := report.Lookup(CheckKeyIOLimitController)
			if (err == nil) != (tc.wantError == nil) || (tc.wantError != nil && !errors.Is(err, tc.wantError)) || check.State != tc.want || check.Source != SourceHelperProbe || helper.terminated != 1 || !report.Helpers[0].Released {
				t.Fatalf("check=%+v error=%v helper=%+v", check, err, report.Helpers)
			}
			if (check.State == StateUnavailable) != (check.Kind == KindEnvironment) {
				t.Fatalf("kind %q for state %s", check.Kind, check.State)
			}
		})
	}
}
