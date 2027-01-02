package finalize

import (
	"testing"
	"time"
)

// TestVerificationOfAChangedGeneration emits one log line and one crash of
// mon.a after the activation and then restarts, removes or replaces the
// container, or makes its log driver rotate. The verification covers only the
// container generation that it selected at activation. Every other case is a
// gap, and a check with a gap is never clean.
//
// The fake engine keeps one log and one crash directory for each container ID,
// as Docker does across a restart of the same container. Nothing here shows
// what a real restart, removal or rotation leaves readable.
func TestVerificationOfAChangedGeneration(t *testing.T) {
	const (
		monID       = "mon"
		firstCrash  = "2026-10-23T01:02:00Z_first"
		secondCrash = "2026-10-23T01:04:00Z_second"
	)
	later := verifyStart.Add(2 * time.Minute).Format(time.RFC3339Nano)
	logLine := func(fx *verifyFixture, container, id string, at time.Duration) {
		fx.line(container, at, daemonLogLine("cluster", "WRN", "id="+id))
	}
	// restarted runs a second generation in the same container. Crashes stay
	// in its writable layer, so those of both generations are found. Its log is
	// not read at all, so the line of the first generation is missing too.
	restarted := func(change func(*fakeVerifyContainer)) func(*verifyFixture) {
		return func(fx *verifyFixture) {
			mon := fx.docker.containers[monID]
			change(mon)
			logLine(fx, monID, "log-second", 3*time.Minute)
			mon.crashes = append(mon.crashes, secondCrash)
		}
	}
	restartedLogs := wantCheck{outcome: VerificationIncomplete, gaps: []string{"mon.a: restarted since the activation"}}
	restartedCrashes := wantCheck{outcome: VerificationIncomplete, permitted: 2, findings: []string{"mon/" + firstCrash, "mon/" + secondCrash},
		gaps: []string{"mon.a: restarted since the activation"}}

	for _, tc := range []struct {
		name string
		// change runs after the events of the first generation.
		change        func(*verifyFixture)
		logs, crashes wantCheck
		outcome       VerificationOutcome
		// logRead is set when the log of the selected generation is read.
		logRead bool
	}{
		{name: "unchanged", change: func(*verifyFixture) {}, outcome: VerificationClean, logRead: true,
			logs:    wantCheck{outcome: VerificationClean, permitted: 1, findings: []string{"mon/log-first"}},
			crashes: wantCheck{outcome: VerificationClean, permitted: 1, findings: []string{"mon/" + firstCrash}}},
		{name: "restart with a new start time", change: restarted(func(mon *fakeVerifyContainer) { mon.startedAt = later }),
			logs: restartedLogs, crashes: restartedCrashes, outcome: VerificationIncomplete},
		{name: "restart with a new restart count", change: restarted(func(mon *fakeVerifyContainer) { mon.restarts++ }),
			logs: restartedLogs, crashes: restartedCrashes, outcome: VerificationIncomplete},
		{name: "restart with both", change: restarted(func(mon *fakeVerifyContainer) { mon.startedAt = later; mon.restarts++ }),
			logs: restartedLogs, crashes: restartedCrashes, outcome: VerificationIncomplete},
		{name: "removal", change: func(fx *verifyFixture) { fx.docker.containers[monID].removed = true }, outcome: VerificationIncomplete,
			logs:    wantCheck{outcome: VerificationIncomplete, gaps: []string{"mon.a: the container was removed"}},
			crashes: wantCheck{outcome: VerificationIncomplete, gaps: []string{"mon.a: the container was removed"}}},
		// Neither the log nor the crash of the new container is read.
		{name: "replacement", change: func(fx *verifyFixture) {
			fx.docker.containers[monID].removed = true
			fx.docker.containers["mon2"] = &fakeVerifyContainer{startedAt: later, process: "ceph-mon", crashes: []string{secondCrash}}
			logLine(fx, "mon2", "log-second", 3*time.Minute)
			for i, c := range fx.snapshot.Containers {
				if c.Role == "mon" {
					fx.snapshot.Containers[i] = crashContainer("mon", "a", "mon2")
				}
			}
		}, outcome: VerificationIncomplete,
			logs:    wantCheck{outcome: VerificationIncomplete, gaps: []string{"mon.a: added after the activation", "mon.a: the container was removed"}},
			crashes: wantCheck{outcome: VerificationIncomplete, gaps: []string{"mon.a: added after the activation", "mon.a: the container was removed"}}},
		// A rotating log is refused as a whole. The crash check does not
		// depend on it.
		{name: "log rotation", change: func(fx *verifyFixture) { fx.docker.containers[monID].maxSize = "10m" }, outcome: VerificationIncomplete,
			logs:    wantCheck{outcome: VerificationIncomplete, gaps: []string{"mon.a: the json-file driver rotates at max-size 10m"}},
			crashes: wantCheck{outcome: VerificationClean, permitted: 1, findings: []string{"mon/" + firstCrash}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newVerifyFixture()
			fx.config.Logs = []LogExpectation{{Name: "log", Daemon: "mon.a", Event: LogClusterWarning, Pattern: `id=`}}
			fx.config.Crashes = []CrashExpectation{{Name: "crash", Daemon: "mon.a"}}
			v := fx.activate(t)
			mon := fx.docker.containers[monID]
			startedAt, restarts := mon.startedAt, mon.restarts
			logLine(fx, monID, "log-first", time.Minute)
			mon.crashes = append(mon.crashes, firstCrash)
			tc.change(fx)
			report := fx.evaluate(t, v)

			tc.logs.compare(t, "logs", report.Logs)
			tc.crashes.compare(t, "crashes", report.Crashes)
			if report.Outcome != tc.outcome {
				t.Errorf("report outcome %s, want %s", report.Outcome, tc.outcome)
			}
			// The source is the generation of the activation, not a later one.
			source := report.Sources[0]
			if source.ContainerID != monID || source.StartedAt != startedAt || source.RestartCount != restarts || (source.LogBytes > 0) != tc.logRead {
				t.Errorf("source %+v, want %s started %s with %d restarts, log read %v", source, monID, startedAt, restarts, tc.logRead)
			}
		})
	}
}
