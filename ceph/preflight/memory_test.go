package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestMemoryLimitProbeClassificationAndCleanup(t *testing.T) {
	observed, _ := json.Marshal(memorylimit.Snapshot{Identity: memorylimit.Identity{PID: 1, Start: "1", Path: "/docker/owned", Inode: 2}, Swap: "max", Events: map[string]uint64{"high": 0, "max": 0, "oom": 0, "oom_kill": 0}, Limits: map[string]string{"memory.high": "max", "memory.max": "max"}})
	for _, tc := range []struct {
		name      string
		data      []byte
		probeErr  error
		want      State
		wantError bool
	}{
		{"observed", observed, nil, StateObserved, false},
		{"missing controller", []byte(`{"unavailable":"the target has no memory.high/max controller"}`), nil, StateUnavailable, false},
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
			report := &Report{Checks: plan([]Capability{CapabilityMemoryLimit})}
			err := errors.Join(observeMemoryLimit(t.Context(), probes, "fixture", report)...)
			if (err != nil) != tc.wantError || report.state(CheckKeyMemoryController) != tc.want || helper.terminated != 1 || !report.Helpers[0].Released {
				t.Fatalf("state=%s error=%v helper=%+v", report.state(CheckKeyMemoryController), err, report.Helpers)
			}
		})
	}
}
