package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestIOLimitProbeClassificationAndCleanup(t *testing.T) {
	observed, _ := json.Marshal(iolimit.Snapshot{Identity: iolimit.Identity{PID: 1, Inode: 2}, Device: "8:0", Limits: map[string]string{"rbps": "max", "wbps": "max", "riops": "max", "wiops": "max"}})
	for _, tc := range []struct {
		name      string
		data      []byte
		probeErr  error
		want      State
		wantError bool
	}{
		{"observed", observed, nil, StateObserved, false},
		{"missing controller", []byte(`{"unavailable":"the target has no io.max controller"}`), nil, StateUnavailable, false},
		{"denied", []byte(`{"unavailable":"the engine denies access to the target cgroup"}`), nil, StateUnavailable, false},
		{"read failure", []byte(`{"error":"read failed"}`), nil, StateUnknown, true},
		{"malformed", []byte("{}"), nil, StateUnknown, true},
		{"image failure", nil, errors.New("missing python"), StateUnknown, true},
		{"cancelled", nil, context.Canceled, StateUnknown, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			helper := &testContainer{id: "owned", run: func(context.Context, []string) (supervised.Report, error) {
				return supervised.Report{Stdout: tc.data}, tc.probeErr
			}}
			probes := &testProbes{starts: []testStart{{ctr: helper}}}
			report := &Report{Checks: plan([]Capability{CapabilityIOLimit})}
			err := errors.Join(observeIOLimit(t.Context(), probes, "fixture", report)...)
			if (err != nil) != tc.wantError || report.state(CheckKeyIOLimitController) != tc.want || helper.terminated != 1 || !report.Helpers[0].Released {
				t.Fatalf("state=%s error=%v helper=%+v", report.state(CheckKeyIOLimitController), err, report.Helpers)
			}
		})
	}
}
