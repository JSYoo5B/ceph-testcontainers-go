package integration_test

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

func TestManagerDenialWithMethods(t *testing.T) {
	const prefix = "2026-01-01T00:00:00.000+0000 7f0000000000 10 monclient(hunting): handle_auth_bad_method "
	const denied = prefix + "old_auth_method 2 result (13) Permission denied allowed_methods [2]"
	const methods = prefix + "server allowed_methods [2] but i only support [2]"
	start := time.Unix(10, 0)
	later := start.Add(time.Second)
	for _, tc := range []struct {
		name      string
		status    diagnostics.LogStatus
		since, at time.Time
		text      string
		want      bool
	}{
		{"respawn", diagnostics.LogComplete, start, later, denied, true},
		{"methods only", diagnostics.LogComplete, start, later, methods, false},
		{"earlier process", diagnostics.LogComplete, start.Add(-2 * time.Second), start.Add(-time.Second), denied, false},
		{"before trigger", diagnostics.LogComplete, later, start, denied, false},
		{"truncated", diagnostics.LogTruncated, start, later, denied, false},
	} {
		log := &diagnostics.ProcessLog{
			LogSource: diagnostics.LogSource{Status: tc.status},
			Start:     diagnostics.LogLine{Time: start},
			Lines:     []diagnostics.LogLine{{Time: tc.at, Text: tc.text}},
		}
		if got := managerDenialWithMethods(log, tc.since); got != tc.want {
			t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
		}
	}
}
