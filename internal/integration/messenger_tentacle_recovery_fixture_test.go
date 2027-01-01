package integration_test

import (
	_ "embed"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

//go:embed scripts/tentacle_recovery_driver.py
var tentacleRecoveryDriver string

// TestTentacleRecoveryMarkers drives the real producer with synthetic command
// outcomes. It verifies reporting and ordering without a cluster or credentials.
func TestTentacleRecoveryMarkers(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	for _, tc := range []struct {
		mode          string
		ttl           time.Duration
		idle, maximum string
	}{
		{"", 48 * time.Second, "98", "3.375"},
		{"short-tickets", 12 * time.Second, "26", ""},
	} {
		ttl, probe, err := tentacleRecoveryProfile(tc.mode)
		if err != nil || ttl != tc.ttl {
			t.Fatalf("mode %q: lifetime %v, error %v", tc.mode, ttl, err)
		}
		cmd := exec.CommandContext(t.Context(), python, "-I", "-c", tentacleRecoveryDriver, probe, tc.idle, tc.maximum)
		cmd.Dir = t.TempDir()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("mode %q session markers: %v: %s", tc.mode, err, out)
		}
	}
	if _, _, err := tentacleRecoveryProfile("unknown"); err == nil {
		t.Fatal("accepted unknown recovery mode")
	}
}

func TestTentacleRecoveryEvents(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(160 * time.Second)
	line := func(at time.Time, msg string) string {
		return at.Format(time.RFC3339Nano) + " " + msg + " private-output\n"
	}
	input := line(start.Add(-1), "permission denied") + line(start, "permission denied") + line(start, "unrelated") +
		line(start.Add(time.Second), "rotating keys expired way too early") +
		line(start.Add(45*time.Second), "ceph_decode_ticket could not get service secret") +
		line(start.Add(98*time.Second), "could not verify old ticket") +
		line(end.Add(-time.Microsecond), "could not verify old ticket") + line(end, "EACCES")
	want := []string{"00:00:00.000000 refusal", "00:00:01.000000 rotation-expired", "00:00:45.000000 generation-unavailable", "00:01:38.000000 reclaim-rejected", "00:02:39.999999 reclaim-rejected"}
	if got := recoveryEvents([]byte(input), start, end); !slices.Equal(got, want) {
		t.Fatal("unexpected event selection")
	}
	if got := recoveryEvents([]byte(input), start, start.Add(time.Second)); !slices.Equal(got, want[:1]) {
		t.Fatal("early failure included later events")
	}
	if len(recoveryEvents([]byte(strings.Repeat(input, 100)), start, end)) != 64 {
		t.Fatal("event cap")
	}
}

func TestTentacleClientFilter(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/restarting", nil, 0600); err != nil {
		t.Fatal(err)
	}
	// Age the restart marker past the former cutoff without sleeping.
	start := time.Now().Add(-98 * time.Second)
	if err := os.Chtimes(dir+"/restarting", start, start); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), python, "-I", "-c", strings.ReplaceAll(tentacleFilter, "/tmp/", "./"))
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader("irrelevant private-output\n" + strings.Repeat("monclient(hunting): permission denied private-output\n", 70))
	out, err := cmd.Output()
	if err != nil || strings.Contains(string(out), "private-output") || len(strings.Fields(string(out))) != 128 {
		t.Fatal("expected only 64 sanitized client events")
	}
	if len(recoveryEvents(out, start, time.Now().Add(time.Second))) != 64 {
		t.Fatal("invalid client events")
	}
}
