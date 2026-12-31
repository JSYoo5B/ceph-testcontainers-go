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

// A respawn is told by the new process alone: the replaced one can lose its
// marker, and a module client of the replaced one can be denied as well.
func TestRefusedBootstrap(t *testing.T) {
	const prefix = "2026-01-01T00:00:00.000+0000 7f0000000000 "
	const start = prefix + " 0 ceph version 20.2.3 (0) tentacle (stable), process ceph-mgr, pid 1"
	const marker = prefix + " 1 mgr respawn  exe_path /proc/self/exe"
	const denied = prefix + "-1 monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"
	const begin = prefix + "10 monclient: get_monmap_and_config"
	const failed = "failed to fetch mon config (--no-mon-config to skip)"
	for _, tc := range []struct {
		name   string
		status diagnostics.LogStatus
		since  int
		lines  []string
		want   int
	}{
		{"marker logged", diagnostics.LogComplete, 0, []string{marker, begin, denied, failed}, 1},
		{"marker lost", diagnostics.LogStartNotFound, 1, []string{start, begin, denied, failed}, 1},
		{"module client denied before", diagnostics.LogComplete, 1, []string{start, denied, begin, denied, failed}, 2},
		{"running process denied", diagnostics.LogComplete, 1, []string{start, denied}, -1},
		{"not failed yet", diagnostics.LogComplete, 1, []string{start, begin, denied}, -1},
		{"start not shown", diagnostics.LogComplete, 1, []string{start, denied, failed}, -1},
		{"before the key change", diagnostics.LogComplete, 3, []string{begin, denied, failed, start}, -1},
		{"began before the key change", diagnostics.LogComplete, 1, []string{begin, denied, failed}, -1},
		{"truncated", diagnostics.LogTruncated, 0, []string{marker, begin, denied, failed}, -1},
	} {
		log := &diagnostics.ProcessLog{LogSource: diagnostics.LogSource{Status: tc.status}}
		for i, text := range tc.lines {
			log.Lines = append(log.Lines, diagnostics.LogLine{Time: time.Unix(int64(i), 0), Text: text})
		}
		got, found := refusedBootstrap(log, time.Unix(int64(tc.since), 0))
		if found != (tc.want >= 0) || found && got != log.Lines[tc.want] {
			t.Errorf("%s: got %+v, %t, want line %d", tc.name, got, found, tc.want)
		}
	}
}
