package integration_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Docker-free fixtures for the bounded memory-limit window judgement. All
// readings are synthetic files in the cgroup v2 format and all engine and
// process records are literals; no engine, container or native cgroup was
// involved.
//
// Not covered: no native memory pressure, no real OOM or victim observation,
// no event-handle survival through cgroup teardown, no recovery, no OSD data
// durability, and no engine or kernel qualification. A fixture pass shows the
// classifier's rules, not a native effect.

var memGen = containerGeneration{ID: "m1", StartedAt: "2026-10-25T00:00:00.000000001Z"}

var memT0 = time.Date(2026, 10, 25, 0, 0, 10, 0, time.UTC)

const memCeiling = 33554432 // 32 MiB, a fixture value and not a product default

const (
	memEventsBase = "low 0\nhigh 0\n"
	memEventsZero = memEventsBase + "max 3\noom 1\noom_kill 0\noom_group_kill 0\n"
	memEventsHit  = memEventsBase + "max 9\noom 1\noom_kill 0\noom_group_kill 0\n"
	memEventsKill = memEventsBase + "max 9\noom 2\noom_kill 1\noom_group_kill 0\n"
)

func memGroup(t *testing.T, controllers, max, swap, current, events string) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"cgroup.controllers":  controllers,
		"memory.max":          max,
		"memory.swap.max":     swap,
		"memory.current":      current,
		"memory.events.local": events,
	}
	for name, data := range files {
		if data == "-" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func memRead(t *testing.T, group string, at time.Time) *memoryWitness {
	t.Helper()
	w, err := readMemoryWitness(memGen, group, at)
	if err != nil {
		t.Fatal(err)
	}
	return &w
}

// memWindow builds a complete daemon-victim window; each case mutates it.
func memWindow(t *testing.T, afterEvents string) memoryPressureRecord {
	t.Helper()
	return memoryPressureRecord{
		Generation:   memGen,
		Expected:     memoryLimit{Bytes: memCeiling},
		PID:          7,
		ProcessStart: "12345",
		ProcsBefore:  memoryProcs{Observed: true, PIDs: []int{7}},
		ExecStart:    memT0.Add(time.Second),
		ExecEnd:      memT0.Add(7 * time.Second),
		Before:       memRead(t, memGroup(t, "cpu memory\n", "33554432\n", "0\n", "1000\n", memEventsZero), memT0),
		After:        memRead(t, memGroup(t, "cpu memory\n", "33554432\n", "0\n", "0\n", afterEvents), memT0.Add(8*time.Second)),
		Exit: &memoryDaemonExit{
			Generation: memGen, OOMKilled: true, ExitCode: 137,
			FinishedAt: memT0.Add(4 * time.Second),
		},
	}
}

func TestMemoryWitnessParsesRealFormats(t *testing.T) {
	if l, err := parseMemoryLimit("max\n", false); err != nil || !l.Unlimited {
		t.Fatalf("max: %+v %v", l, err)
	}
	if l, err := parseMemoryLimit("0\n", true); err != nil || l.Unlimited || l.Bytes != 0 {
		t.Fatalf("swap zero: %+v %v", l, err)
	}
	if l, err := parseMemoryLimit("33554432\n", false); err != nil || l.Bytes != memCeiling {
		t.Fatalf("finite: %+v %v", l, err)
	}
	for name, in := range map[string]string{
		"empty": "", "no newline": "100", "zero max": "0\n", "negative": "-1\n", "two lines": "1\n2\n",
		"leading zero": "01\n", "text": "lots\n", "two fields": "1 2\n", "overflow": "18446744073709551616\n",
	} {
		if _, err := parseMemoryLimit(in, false); !errors.Is(err, errMemoryWitnessMalformed) {
			t.Errorf("%s: accepted or wrong error: %v", name, err)
		}
	}
	if _, err := parseMemoryLimit("-\n", true); err == nil {
		t.Error("dash accepted")
	}
	if e, err := parseMemoryEventsLocal(memEventsKill); err != nil || e != (memoryEvents{Max: 9, OOM: 2, OOMKill: 1}) {
		t.Fatalf("events: %+v %v", e, err)
	}
	for name, in := range map[string]string{
		"empty":           "",
		"missing oom":     "max 1\noom_kill 0\n",
		"missing max":     "oom 1\noom_kill 0\n",
		"missing kill":    "max 1\noom 1\n",
		"duplicate":       "max 1\nmax 2\noom 1\noom_kill 0\n",
		"non integer":     "max 1\noom x\noom_kill 0\n",
		"negative":        "max 1\noom -1\noom_kill 0\n",
		"extra field":     "max 1 2\noom 1\noom_kill 0\n",
		"empty value key": "max\noom 1\noom_kill 0\n",
	} {
		if _, err := parseMemoryEventsLocal(in); !errors.Is(err, errMemoryWitnessMalformed) {
			t.Errorf("%s: accepted or wrong error: %v", name, err)
		}
	}
}

func TestMemoryWitnessReaderRefusesMissingAndHierarchicalEvidence(t *testing.T) {
	good := func() string { return memGroup(t, "memory\n", "33554432\n", "0\n", "5\n", memEventsZero) }
	if w, err := readMemoryWitness(memGen, good(), memT0); err != nil || !w.ControllerListed || w.Current != 5 {
		t.Fatalf("good: %+v %v", w, err)
	}
	// An unlisted controller is a valid, ineligible reading without files.
	if w, err := readMemoryWitness(memGen, memGroup(t, "cpu\n", "-", "-", "-", "-"), memT0); err != nil || w.ControllerListed {
		t.Fatalf("controller unlisted: %+v %v", w, err)
	}
	for name, dir := range map[string]string{
		"no controllers file": memGroup(t, "-", "33554432\n", "0\n", "5\n", memEventsZero),
		"no max":              memGroup(t, "memory\n", "-", "0\n", "5\n", memEventsZero),
		"no swap":             memGroup(t, "memory\n", "33554432\n", "-", "5\n", memEventsZero),
		"no current":          memGroup(t, "memory\n", "33554432\n", "0\n", "-", memEventsZero),
		"no local events":     memGroup(t, "memory\n", "33554432\n", "0\n", "5\n", "-"),
	} {
		if _, err := readMemoryWitness(memGen, dir, memT0); !errors.Is(err, errMemoryWitnessUnavail) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The hierarchical memory.events must never stand in for the local file.
	hier := memGroup(t, "memory\n", "33554432\n", "0\n", "5\n", "-")
	if err := os.WriteFile(filepath.Join(hier, "memory.events"), []byte(memEventsKill), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readMemoryWitness(memGen, hier, memT0); !errors.Is(err, errMemoryWitnessUnavail) {
		t.Errorf("hierarchical events accepted: %v", err)
	}
	for name, dir := range map[string]string{
		"null-like max":  memGroup(t, "memory\n", "\n", "0\n", "5\n", memEventsZero),
		"bad current":    memGroup(t, "memory\n", "33554432\n", "0\n", "x\n", memEventsZero),
		"bad controller": memGroup(t, "memory memory\n", "33554432\n", "0\n", "5\n", memEventsZero),
		"bad events":     memGroup(t, "memory\n", "33554432\n", "0\n", "5\n", "max 1\n"),
	} {
		if _, err := readMemoryWitness(memGen, dir, memT0); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := readMemoryWitness(containerGeneration{}, good(), memT0); !errors.Is(err, errMemoryWitnessGeneration) {
		t.Errorf("incomplete generation: %v", err)
	}
}

func TestMemoryPressureOutcomes(t *testing.T) {
	r := memWindow(t, memEventsKill)
	if v, err := classifyMemoryPressure(r); v != memoryDaemonVictim || err != nil {
		t.Fatalf("complete victim window: %v %v", v, err)
	}
	running := &memoryDaemonExit{Generation: memGen, Running: true}
	for _, c := range []struct {
		name  string
		after string
		exit  *memoryDaemonExit
		want  memoryPressureVerdict
	}{
		{"limit not reached", memEventsZero, running, memoryLimitNotReached},
		{"limit hit, daemon survived", memEventsHit, running, memoryLimitHitSurvived},
	} {
		w := memWindow(t, c.after)
		w.Exit = c.exit
		if v, err := classifyMemoryPressure(w); v != c.want || err != nil {
			t.Errorf("%s: %v %v", c.name, v, err)
		}
	}
	// Several kills, a helper in the cgroup, a helper seen later and a daemon
	// that was not the only member are all other-or-unknown, never the daemon.
	for name, c := range map[string]struct {
		mutate func(*memoryPressureRecord)
		reason string
	}{
		"two kills": {func(r *memoryPressureRecord) {
			r.After.Events.OOMKill = r.Before.Events.OOMKill + 2
		}, "2 kills were counted, not exactly one"},
		"helper present before": {func(r *memoryPressureRecord) { r.ProcsBefore.PIDs = []int{7, 9} }, "daemon was not the only cgroup member"},
		"helper seen later":     {func(r *memoryPressureRecord) { r.OtherProcSeen = true }, "daemon was not the only cgroup member"},
		"other pid is the only": {func(r *memoryPressureRecord) { r.ProcsBefore.PIDs = []int{9} }, "daemon was not the only cgroup member"},
		"empty membership":      {func(r *memoryPressureRecord) { r.ProcsBefore.PIDs = nil }, "daemon was not the only cgroup member"},
		"exit not an OOM exit":  {func(r *memoryPressureRecord) { r.Exit.OOMKilled = false }, "engine does not report an OOM exit"},
		"daemon still running":  {func(r *memoryPressureRecord) { r.Exit.Running = true }, "daemon is still running"},
	} {
		w := memWindow(t, memEventsKill)
		c.mutate(&w)
		if v, err := classifyMemoryPressure(w); v != memoryOtherVictim || !errors.Is(err, errMemoryPressure) || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%s: %v %v, want %q", name, v, err, c.reason)
		}
	}
}

func TestMemoryPressureRefusesIncompleteEvidence(t *testing.T) {
	cases := map[string]struct {
		mutate func(*memoryPressureRecord)
		reason string
	}{
		"generation incomplete":       {func(r *memoryPressureRecord) { r.Generation = containerGeneration{} }, "frozen generation is incomplete"},
		"record id differs":           {func(r *memoryPressureRecord) { r.Generation.ID = "m2" }, "readings do not belong to the declared daemon generation"},
		"record start differs":        {func(r *memoryPressureRecord) { r.Generation.StartedAt = "2026-10-25T00:01:00Z" }, "readings do not belong to the declared daemon generation"},
		"after from another start":    {func(r *memoryPressureRecord) { r.After.Generation.StartedAt = "2026-10-25T00:01:00Z" }, "readings do not belong to the declared daemon generation"},
		"before from another id":      {func(r *memoryPressureRecord) { r.Before.Generation.ID = "m2" }, "readings do not belong to the declared daemon generation"},
		"post-window reading gone":    {func(r *memoryPressureRecord) { r.After = nil }, "post-window reading is unavailable"},
		"first reading time missing":  {func(r *memoryPressureRecord) { r.Before.At = time.Time{} }, "a witness reading time is not recorded"},
		"second reading time missing": {func(r *memoryPressureRecord) { r.After.At = time.Time{} }, "a witness reading time is not recorded"},
		"first reading too late":      {func(r *memoryPressureRecord) { r.Before.At = r.ExecStart.Add(time.Millisecond) }, "first reading was taken after the step was dispatched"},
		"second reading too early":    {func(r *memoryPressureRecord) { r.After.At = r.ExecEnd.Add(-time.Millisecond) }, "second reading was taken before the window ended"},
		"window not ordered":          {func(r *memoryPressureRecord) { r.ExecEnd = r.ExecStart }, "window is not ordered"},
		"window start missing":        {func(r *memoryPressureRecord) { r.ExecStart = time.Time{} }, "window is not ordered"},
		"expected limit unlimited":    {func(r *memoryPressureRecord) { r.Expected = memoryLimit{Unlimited: true} }, "expected limit is not finite"},
		"expected limit zero":         {func(r *memoryPressureRecord) { r.Expected = memoryLimit{} }, "expected limit is not finite"},
		"limit differs from expect":   {func(r *memoryPressureRecord) { r.Expected.Bytes *= 2 }, "installed memory.max differs"},
		"limit removed after":         {func(r *memoryPressureRecord) { r.After.Max = memoryLimit{Unlimited: true} }, "installed memory.max differs"},
		"swap unlimited before":       {func(r *memoryPressureRecord) { r.Before.SwapMax = memoryLimit{Unlimited: true} }, "swap is not bounded to zero"},
		"swap finite after":           {func(r *memoryPressureRecord) { r.After.SwapMax = memoryLimit{Bytes: 4096} }, "swap is not bounded to zero"},
		"max counter decreased":       {func(r *memoryPressureRecord) { r.After.Events.Max = 1 }, "local counter decreased"},
		"oom counter decreased":       {func(r *memoryPressureRecord) { r.After.Events.OOM = 0 }, "local counter decreased"},
		"kill counter decreased":      {func(r *memoryPressureRecord) { r.Before.Events.OOMKill = 5 }, "local counter decreased"},
		"kill without oom":            {func(r *memoryPressureRecord) { r.After.Events.OOM = r.Before.Events.OOM }, "local counters advanced inconsistently"},
		"oom without max":             {func(r *memoryPressureRecord) { r.After.Events.Max = r.Before.Events.Max }, "local counters advanced inconsistently"},
		"daemon outcome unobserved":   {func(r *memoryPressureRecord) { r.Exit = nil }, "daemon outcome is unobserved"},
		"exit of another start":       {func(r *memoryPressureRecord) { r.Exit.Generation.StartedAt = "2026-10-25T00:01:00Z" }, "daemon outcome belongs to another container generation"},
		"exit of another id":          {func(r *memoryPressureRecord) { r.Exit.Generation.ID = "m2" }, "daemon outcome belongs to another container generation"},
		"exit before the window":      {func(r *memoryPressureRecord) { r.Exit.FinishedAt = r.ExecStart.Add(-time.Millisecond) }, "daemon exit time is outside"},
		"exit after the window":       {func(r *memoryPressureRecord) { r.Exit.FinishedAt = r.ExecEnd.Add(time.Millisecond) }, "daemon exit time is outside"},
		"exit time missing":           {func(r *memoryPressureRecord) { r.Exit.FinishedAt = time.Time{} }, "daemon exit time is outside"},
		"membership unobserved":       {func(r *memoryPressureRecord) { r.ProcsBefore = memoryProcs{} }, "daemon process identity or cgroup membership is unobserved"},
		"pid missing":                 {func(r *memoryPressureRecord) { r.PID = 0 }, "daemon process identity or cgroup membership is unobserved"},
		"process start missing":       {func(r *memoryPressureRecord) { r.ProcessStart = "" }, "daemon process identity or cgroup membership is unobserved"},
		"stopped without a kill": {func(r *memoryPressureRecord) {
			r.After.Events = r.Before.Events
		}, "without a counted kill"},
		"oom handling without a kill": {func(r *memoryPressureRecord) {
			r.After.Events = memoryEvents{Max: 9, OOM: 2, OOMKill: r.Before.Events.OOMKill}
		}, "without a counted kill"},
	}
	for name, c := range cases {
		w := memWindow(t, memEventsKill)
		c.mutate(&w)
		v, err := classifyMemoryPressure(w)
		if v != memoryPressureIncomplete || !errors.Is(err, errMemoryPressure) || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%s: %v %v, want %q", name, v, err, c.reason)
		}
	}

	// Missing readings or a missing controller are unsupported, never zero.
	noBefore := memWindow(t, memEventsKill)
	noBefore.Before = nil
	if v, _ := classifyMemoryPressure(noBefore); v != memoryPressureUnsupported {
		t.Errorf("missing first reading: %v", v)
	}
	noCtl := memWindow(t, memEventsKill)
	noCtl.After.ControllerListed = false
	if v, _ := classifyMemoryPressure(noCtl); v != memoryPressureUnsupported {
		t.Errorf("controller dropped: %v", v)
	}
	hier := memWindow(t, memEventsKill)
	hier.After.Source = "cgroup-v2-hierarchical:memory"
	if v, err := classifyMemoryPressure(hier); v != memoryPressureIncomplete || err == nil {
		t.Errorf("foreign source: %v %v", v, err)
	}
}
