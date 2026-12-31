package expect

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestHealthBaselineReportsEveryDifference(t *testing.T) {
	const expiry = "2026-11-04T00:00:00.000000+0000"
	base := ceph.HealthSnapshot{FSID: healthFSID, Status: "HEALTH_WARN",
		Checks: map[string]ceph.HealthCheck{
			"A_FUTURE_CODE": {Severity: "HEALTH_WARN"},
			"OSDMAP_FLAGS":  {Severity: "HEALTH_WARN", Count: 1},
			"PG_DEGRADED":   {Severity: "HEALTH_WARN", Count: -2, Summary: "secret pool"},
		},
		Mutes: []ceph.HealthMute{{Code: "OSD_DOWN", Count: 1, ExpiresAt: expiry}, {Code: "SLOW_OPS", Count: 3}},
	}
	observed := ceph.HealthSnapshot{FSID: healthFSID, Status: "HEALTH_ERR",
		Checks: map[string]ceph.HealthCheck{
			"A_FUTURE_CODE": {Severity: "HEALTH_ERR", Count: 1, Muted: true},
			"MON_DOWN":      {Severity: "HEALTH_ERR", Count: 1, Summary: "secret host"},
			"PG_DEGRADED":   {Severity: "HEALTH_WARN", Count: -2},
		},
		Mutes: []ceph.HealthMute{{Code: "OSDMAP_FLAGS", Count: 1, Sticky: true}, {Code: "OSD_DOWN", Count: 2, Sticky: true}, {Code: "A_FUTURE_CODE"}},
	}
	got, err := HealthBaseline{Snapshot: base}.Evaluate(observed)
	if err != nil || got.Matched {
		t.Fatalf("matched=%t err=%v", got.Matched, err)
	}
	want := []HealthDifference{
		{HealthDifferenceStatus, "", "HEALTH_WARN", "HEALTH_ERR"},
		{HealthDifferenceSeverity, "A_FUTURE_CODE", "HEALTH_WARN", "HEALTH_ERR"},
		{HealthDifferenceCount, "A_FUTURE_CODE", "0", "1"},
		{HealthDifferenceMuted, "A_FUTURE_CODE", "unmuted", "muted"},
		{HealthDifferenceMuteAdded, "A_FUTURE_CODE", "absent", "count=0 sticky=false expires=none"},
		{HealthDifferenceCheckAdded, "MON_DOWN", "absent", "HEALTH_ERR count=1 unmuted"},
		{HealthDifferenceCheckRemoved, "OSDMAP_FLAGS", "HEALTH_WARN count=1 unmuted", "absent"},
		{HealthDifferenceMuteAdded, "OSDMAP_FLAGS", "absent", "count=1 sticky=true expires=none"},
		{HealthDifferenceMuteCount, "OSD_DOWN", "1", "2"},
		{HealthDifferenceMuteSticky, "OSD_DOWN", "false", "true"},
		{HealthDifferenceMuteExpiry, "OSD_DOWN", expiry, "none"},
		{HealthDifferenceMuteRemoved, "SLOW_OPS", "count=3 sticky=false expires=none", "absent"},
	}
	if !slices.Equal(got.Mismatches, want) {
		t.Fatalf("differences:\n%v\nwant\n%v", got.Mismatches, want)
	}
	if s := got.String(); strings.Contains(s, "secret") || !strings.HasSuffix(s, "; 4 more") || !strings.Contains(s, "A_FUTURE_CODE count: want 0, observed 1") {
		t.Fatalf("summary: %s", s)
	}
	slices.Reverse(base.Mutes)
	slices.Reverse(observed.Mutes)
	if again, err := (HealthBaseline{Snapshot: base}).Evaluate(observed); err != nil || !slices.Equal(again.Mismatches, want) {
		t.Fatalf("mute order changed the differences: %v %v", again.Mismatches, err)
	}
	// Later changes by the caller do not reach the result.
	summary := got.String()
	base.Checks["PG_DEGRADED"] = ceph.HealthCheck{}
	base.Mutes[0].Count, observed.Mutes[1].Count = 9, 9
	delete(observed.Checks, "MON_DOWN")
	if got.String() != summary || got.Expectation.Snapshot.Checks["PG_DEGRADED"].Count != -2 || len(got.Observed.Checks) != 3 || got.Observed.Mutes[0].Count != 1 {
		t.Fatalf("the result shares caller data: %+v", got)
	}
}

func TestHealthBaselineIgnoresTextAndMuteOrder(t *testing.T) {
	base, observed := healthDown(), healthDown()
	base.Mutes = append(base.Mutes, ceph.HealthMute{Code: "MON_DISK_LOW"})
	observed.Mutes = append([]ceph.HealthMute{{Code: "MON_DISK_LOW", Summary: "other"}}, observed.Mutes...)
	check := observed.Checks["OSD_DOWN"]
	check.Summary, check.Details = "reworded", []string{"b", "a"}
	observed.Checks["OSD_DOWN"] = check
	got, err := HealthBaseline{Snapshot: base}.Evaluate(observed)
	if err != nil || !got.Matched {
		t.Fatalf("text or order differs: %v %v", got, err)
	}
	// One more OSD under the same status and code, which Health with a zero
	// count and Exact accepts.
	check.Count++
	observed.Checks["OSD_DOWN"] = check
	got, err = HealthBaseline{Snapshot: base}.Evaluate(observed)
	if err != nil || fmt.Sprint(got.Mismatches) != "[OSD_DOWN count: want 1, observed 2]" {
		t.Fatalf("count change: %v %v", got, err)
	}
}

func TestHealthBaselineRefusesInputWithoutAVerdict(t *testing.T) {
	other := healthDown()
	other.FSID = healthOther
	other.Mutes[0].Count++
	got, err := HealthBaseline{Snapshot: healthDown()}.Evaluate(other)
	if err != nil || got.Matched || len(got.Mismatches) != 1 || got.Mismatches[0].Reason != HealthDifferenceFSID {
		t.Fatalf("another cluster: %v %v", got, err)
	}
	for name, damage := range map[string]func(*ceph.HealthSnapshot){
		"zero":     func(s *ceph.HealthSnapshot) { *s = ceph.HealthSnapshot{} },
		"fsid":     func(s *ceph.HealthSnapshot) { s.FSID = "" },
		"status":   func(s *ceph.HealthSnapshot) { s.Status = "" },
		"severity": func(s *ceph.HealthSnapshot) { s.Checks["OSD_DOWN"] = ceph.HealthCheck{Summary: "secret"} },
		"code":     func(s *ceph.HealthSnapshot) { s.Checks[""] = ceph.HealthCheck{Severity: "HEALTH_WARN"} },
		"mute":     func(s *ceph.HealthSnapshot) { s.Mutes = append(s.Mutes, ceph.HealthMute{Summary: "secret"}) },
		"expiry":   func(s *ceph.HealthSnapshot) { s.Mutes[0].ExpiresAt = "none" },
		"unmuted":  func(s *ceph.HealthSnapshot) { s.Mutes = nil },
		"worst":    func(s *ceph.HealthSnapshot) { s.Status = "HEALTH_OK" },
		"repeated": func(s *ceph.HealthSnapshot) { s.Mutes = append(s.Mutes, s.Mutes[0]) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := healthDown()
			damage(&bad)
			for _, pair := range []struct {
				base, observed ceph.HealthSnapshot
				invalid        bool
			}{{bad, healthDown(), true}, {healthDown(), bad, false}} {
				got, err := HealthBaseline{Snapshot: pair.base}.Evaluate(pair.observed)
				if err == nil || got.Matched || errors.Is(err, ceph.ErrInvalidRequest) != pair.invalid || strings.Contains(err.Error(), "secret") {
					t.Fatalf("invalid=%t: matched=%t err=%v", pair.invalid, got.Matched, err)
				}
			}
		})
	}
}
