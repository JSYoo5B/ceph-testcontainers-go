//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"slices"
	"testing"
	"time"
)

func TestClockStepPressure(t *testing.T) {
	start := clockPressureTotal("some avg10=0.01 total=123\nfull avg10=0.00 total=12\n")
	if got := clockPressureDelta(start, 140); got != "17" {
		t.Fatalf("some pressure delta = %s", got)
	}
	if got := clockPressureDelta(start, start); got != "0" {
		t.Fatalf("unchanged pressure delta = %s", got)
	}
	for _, data := range []string{"", "full total=1", "some total=x", "some total=-1", "some total=122"} {
		if got := clockPressureDelta(start, clockPressureTotal(data)); got != "unavailable" {
			t.Errorf("invalid or decreasing total in %q gave %s", data, got)
		}
	}
	if got := clockPressureDelta(-1, 140); got != "unavailable" {
		t.Errorf("missing baseline gave %s", got)
	}
}

func TestClockStepEvents(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 10, 0, time.UTC)
	const logs = `2026-01-01T00:00:09Z _set_new_cache_sizes
2026-01-01T00:00:10Z 2026-01-01T00:00:12.000+0000 mon.a@0(leader).osd _set_new_cache_sizes
invalid calling monitor election
2026-01-01T00:00:11Z cluster duplicate calling monitor election
2026-01-01T00:00:12Z mon.a@0(leader) resetting beacon timeouts due to mon delay
2026-01-01T00:00:13.123456789Z mon.b@1(peon).paxos(paxos updating c 1..102) lease_timeout -- calling new election
2026-01-01T00:00:14Z mon.c@2(peon).paxos(paxos active c 1..102) lease_timeout -- calling new election
2026-01-01T00:00:15Z mon.c calling monitor election
2026-01-01T00:00:16Z mon.a is new leader, omitted details
2026-01-01T00:00:17Z _set_new_cache_sizes
`
	want := []string{
		"00:00:10.000000 tick", "00:00:12.000000 mon_delay",
		"00:00:13.123456 lease_timeout updating", "00:00:14.000000 lease_timeout active",
		"00:00:15.000000 election", "00:00:16.000000 leader",
	}
	if got := clockStepEvents(logs, start, start.Add(6*time.Second)); !slices.Equal(got, want) {
		t.Fatalf("step events = %v, want %v", got, want)
	}
}
