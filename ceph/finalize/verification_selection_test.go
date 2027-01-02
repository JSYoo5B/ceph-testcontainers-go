package finalize

import (
	"context"
	"slices"
	"testing"
	"time"

	mobycl "github.com/moby/moby/client"
)

// tracedDocker records the order of the clock, log and crash directory reads
// and runs afterInfo after each clock reading. This releases an event at an
// exact point of the evaluation.
type tracedDocker struct {
	*fakeVerifyDocker
	// calls holds "clock", "logs <container ID>" and "crashes <container ID>".
	calls     []string
	infos     int
	afterInfo func(infos int)
}

func (d *tracedDocker) Info(ctx context.Context, options mobycl.InfoOptions) (mobycl.SystemInfoResult, error) {
	result, err := d.fakeVerifyDocker.Info(ctx, options)
	if err != nil {
		return result, err
	}
	d.calls = append(d.calls, "clock")
	d.infos++
	if d.afterInfo != nil {
		d.afterInfo(d.infos)
	}
	return result, nil
}

func (d *tracedDocker) ContainerLogs(ctx context.Context, id string, options mobycl.ContainerLogsOptions) (mobycl.ContainerLogsResult, error) {
	d.calls = append(d.calls, "logs "+id)
	return d.fakeVerifyDocker.ContainerLogs(ctx, id, options)
}

func (d *tracedDocker) CopyFromContainer(ctx context.Context, id string, options mobycl.CopyFromContainerOptions) (mobycl.CopyFromContainerResult, error) {
	d.calls = append(d.calls, "crashes "+id)
	return d.fakeVerifyDocker.CopyFromContainer(ctx, id, options)
}

// activateTraced activates a verification of fx over a tracedDocker and moves
// the engine's clock to end.
func activateTraced(t *testing.T, fx *verifyFixture, end time.Time) (*Verification, *tracedDocker) {
	t.Helper()
	traced := &tracedDocker{fakeVerifyDocker: fx.docker}
	v, err := newVerification(fx.config)
	if err != nil {
		t.Fatal(err)
	}
	fx.wire(v)
	v.docker = func(context.Context) (verificationDocker, func(), error) { return traced, func() {}, nil }
	if err := v.activate(t.Context()); err != nil {
		t.Fatal(err)
	}
	fx.docker.clock = end
	return v, traced
}

// checkLogReadAfterWindow requires one read of the container's log, over the
// window from verifyStart to end and after the clock reading that ends it.
func checkLogReadAfterWindow(t *testing.T, traced *tracedDocker, container string, end time.Time) {
	t.Helper()
	read := "logs " + container
	i := slices.Index(traced.calls, read)
	if traced.infos != 2 || i < 0 || slices.Contains(traced.calls[i+1:], read) || slices.Contains(traced.calls[i:], "clock") {
		t.Errorf("engine calls %q, want one %q after the second clock reading", traced.calls, read)
	}
	if options := traced.logOptions[container]; options.Since != dockerTimestamp(verifyStart) || options.Until != dockerTimestamp(end) {
		t.Errorf("log window %s to %s, want %s to %s", options.Since, options.Until, dockerTimestamp(verifyStart), dockerTimestamp(end))
	}
}

// A log line is selected by its engine timestamp inside the window. A crash is
// selected because its identity is new, whatever timestamp its metadata has.
// The fixture's crashes carry a timestamp one minute after the start, which is
// after the end in one case and before it in another. The late line and the
// late crash become readable after the clock reading that ends the window and
// before any read.
func TestVerificationSelectsLogsByTimeAndCrashesByIdentity(t *testing.T) {
	const earlyCrash, lateCrash = "2026-10-23T01:00:10Z_early", "2026-10-23T01:00:20Z_late"
	logs := wantCheck{outcome: VerificationClean, permitted: 3, findings: []string{"mon/log-inside", "mon/log-at-end", "mon/log-at-start"}}
	crashes := wantCheck{outcome: VerificationClean, permitted: 2, findings: []string{"osd1/" + earlyCrash, "osd1/" + lateCrash}}
	incompleteCrash := crashes
	incompleteCrash.outcome, incompleteCrash.gaps = VerificationIncomplete, []string{"osd.1: crash " + lateCrash + " has no done marker yet"}

	for _, tc := range []struct {
		name string
		end  time.Duration
		// driver is the log driver of the mon.
		driver string
		// lateNotDone leaves the late crash without its done marker.
		lateNotDone   bool
		logs, crashes wantCheck
		// matched is how many lines the required log expectation matched.
		matched int
	}{
		{name: "metadata timestamp after the end", end: 30 * time.Second, driver: "json-file", logs: logs, crashes: crashes, matched: 3},
		{name: "metadata timestamp before the end", end: 2 * time.Minute, driver: "json-file", logs: logs, crashes: crashes, matched: 3},
		{name: "late crash without done marker", end: 30 * time.Second, driver: "json-file", lateNotDone: true, logs: logs, crashes: incompleteCrash, matched: 3},
		// An unsupported driver is refused without a read. The required
		// expectation stays unsatisfied, and the crash check is not affected.
		{name: "unsupported log driver", end: 30 * time.Second, driver: "local", crashes: crashes,
			logs: wantCheck{outcome: VerificationUnexpected, gaps: []string{`mon.a: log driver "local" is not covered`}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newVerifyFixture()
			fx.config.Logs = []LogExpectation{{Name: "log", Daemon: "mon.a", Event: LogClusterWarning, Pattern: `id=`, Required: true}}
			fx.config.Crashes = []CrashExpectation{{Name: "crash", Daemon: "osd.1"}}
			fx.docker.containers["mon"].driver = tc.driver
			end := verifyStart.Add(tc.end)
			v, traced := activateTraced(t, fx, end)

			logLine := func(id string, offset time.Duration) {
				fx.line("mon", offset, daemonLogLine("cluster", "WRN", "id="+id))
			}
			logLine("log-inside", 10*time.Second)
			logLine("log-at-end", tc.end)
			logLine("log-at-start", 0)
			logLine("log-before-start", -time.Nanosecond)
			osd1 := fx.docker.containers["osd1"]
			osd1.crashes = append(osd1.crashes, earlyCrash)
			traced.afterInfo = func(infos int) {
				if infos != 2 {
					return
				}
				logLine("log-after-end", tc.end+time.Nanosecond)
				osd1.crashes = append(osd1.crashes, lateCrash)
				osd1.notDone = map[string]bool{lateCrash: tc.lateNotDone}
			}
			report := fx.evaluate(t, v)

			tc.logs.compare(t, "logs", report.Logs)
			tc.crashes.compare(t, "crashes", report.Crashes)
			if got := report.Logs.Expectations[0]; got.Matched != tc.matched || got.Satisfied != (tc.matched > 0) {
				t.Errorf("log expectation %+v, want %d matches", got, tc.matched)
			}
			source := report.Sources[0]
			if source.ContainerID != "mon" || source.LogDriver != tc.driver || (source.LogBytes > 0) != (tc.matched > 0) {
				t.Errorf("source %+v, want the mon with driver %s", source, tc.driver)
			}
			if tc.matched > 0 {
				checkLogReadAfterWindow(t, traced, "mon", end)
			} else if slices.Contains(traced.calls, "logs mon") {
				t.Errorf("the refused log was read: %q", traced.calls)
			}
		})
	}
}

// The lines of a json-file log that the native retention test writes: a
// warning early in the window, an INF line that quotes a WRN marker, a run of
// INF lines and a warning at the tail. Only the two warnings are events. The
// fake engine honors the requested window, so this shows nothing about the
// diagnostic tail or the retention of a real log.
func TestVerificationOfAJSONFileLog(t *testing.T) {
	for _, tc := range []struct {
		name string
		// lostTail leaves the tail warning out of the engine's log.
		lostTail bool
		logs     wantCheck
		// matched is how often each required expectation matched.
		matched map[string]int
	}{
		{name: "both warnings", matched: map[string]int{"early": 1, "quoted": 0, "tail": 1},
			logs: wantCheck{outcome: VerificationUnexpected, permitted: 2, findings: []string{"mon/early", "mon/tail"}}},
		{name: "lost tail warning", lostTail: true, matched: map[string]int{"early": 1, "quoted": 0, "tail": 0},
			logs: wantCheck{outcome: VerificationUnexpected, permitted: 1, findings: []string{"mon/early"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newVerifyFixture()
			for _, id := range []string{"early", "tail", "quoted"} {
				fx.config.Logs = append(fx.config.Logs, LogExpectation{Name: id, Required: true, Daemon: "mon.a", Event: LogClusterWarning, Pattern: "id=" + id})
			}
			fx.docker.containers["mon"].driver = "json-file"
			end := verifyStart.Add(30 * time.Second)
			v, traced := activateTraced(t, fx, end)
			fx.line("mon", 5*time.Second, daemonLogLine("cluster", "WRN", "id=early"))
			fx.line("mon", 6*time.Second, daemonLogLine("cluster", "INF", "id=quoted quotes [WRN]"))
			for i, id := range numbered(10, "noise-%02d") {
				fx.line("mon", 7*time.Second+time.Duration(i)*time.Millisecond, daemonLogLine("cluster", "INF", "id="+id))
			}
			if !tc.lostTail {
				fx.line("mon", 20*time.Second, daemonLogLine("cluster", "WRN", "id=tail"))
			}
			report := fx.evaluate(t, v)

			tc.logs.compare(t, "logs", report.Logs)
			wantCheck{outcome: VerificationClean}.compare(t, "crashes", report.Crashes)
			for _, got := range report.Logs.Expectations {
				if want := tc.matched[got.Name]; got.Matched != want || got.Satisfied != (want > 0) {
					t.Errorf("expectation %+v, want %d matches", got, want)
				}
			}
			if source := report.Sources[0]; source.LogDriver != "json-file" || source.LogBytes == 0 || source.ContainerID != "mon" {
				t.Errorf("source %+v", source)
			}
			checkLogReadAfterWindow(t, traced, "mon", end)
		})
	}
}
