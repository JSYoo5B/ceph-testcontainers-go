package integration_test

import (
	"regexp"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
)

func TestVerificationRestartNoDownWarning(t *testing.T) {
	expectation := restartNoDownWarning()
	if expectation.Daemon != "mon.a" || expectation.Event != finalize.LogClusterWarning ||
		expectation.Required || expectation.MaxCount != 0 {
		t.Fatalf("restart warning must be optional for the MON and admit repeated deliveries: %+v", expectation)
	}
	pattern := regexp.MustCompile(expectation.Pattern)
	const cluster = "cluster 2026-10-26T10:00:02.000000+0000 mon.a (mon.0) 88 : cluster [WRN] "
	const daemon = "2026-10-26T10:00:02.000+0000 7f3a1c0e5640  0 log_channel(cluster) log [WRN] : "
	const warning = "Health check failed: nodown flag(s) set (OSDMAP_FLAGS)"
	for _, tc := range []struct {
		name string
		line string
		want bool
	}{
		{"delayed cluster warning", cluster + warning, true},
		{"numeric cluster warning", "cluster 2026-10-26T10:00:02.000000+0000 mon.a (mon.0) 88 : cluster 3 " + warning, true},
		{"daemon copy", daemon + warning, true},
		{"unrelated warning", cluster + "Health check failed: 1 osds down (OSD_DOWN)", false},
		{"additional flag", cluster + "Health check failed: nodown,noout flag(s) set (OSDMAP_FLAGS)", false},
		{"quoted setup warning", cluster + "unrelated warning quoted: " + cluster + warning, false},
		{"error severity", "cluster 2026-10-26T10:00:02.000000+0000 mon.a (mon.0) 88 : cluster [ERR] " + warning, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := pattern.MatchString(tc.line); got != tc.want {
				t.Fatalf("restart warning matched = %t, want %t for %q", got, tc.want, tc.line)
			}
		})
	}
}

func TestRestartWarningScope(t *testing.T) {
	const prefix = "cluster 2026-10-26T10:00:02.000000+0000 mon.a (mon.0) 88 : cluster [WRN] Health check "
	for _, spans := range []bool{true, false} {
		for message, want := range map[string]bool{
			"update: 2 pool(s) have no replicas configured (POOL_NO_REDUNDANCY)": true,
			"failed: 1 osds down (OSD_DOWN)":                                     spans,
			"failed: 1 host (1 osds) down (OSD_HOST_DOWN)":                       spans,
			"failed: 1 root (1 osds) down (OSD_ROOT_DOWN)":                       spans,
			"failed: 2 osds down (OSD_DOWN)":                                     false,
			"failed: 1 osds down (OSD_HOST_DOWN)":                                false,
			"failed: 1 pgs inactive (PG_AVAILABILITY)":                           false,
			"failed: 1 osds down (OSD_DOWN) extra":                               false,
		} {
			matched := false
			for _, rule := range restartHealthWarnings(spans) {
				if rule.Daemon != "mon.a" || rule.Event != finalize.LogClusterWarning || rule.Required {
					t.Fatal(rule)
				}
				matched = matched || regexp.MustCompile(rule.Pattern).MatchString(prefix+message)
			}
			if matched != want {
				t.Errorf("spans stop %t: %q matched=%t", spans, message, matched)
			}
		}
	}
}
