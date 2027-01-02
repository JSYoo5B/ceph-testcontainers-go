package finalize

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

// limitFixture is a verifyFixture where the events of mon.a are permitted and
// those of every other source are unexpected.
type limitFixture struct {
	*verifyFixture
	emitted time.Duration
}

func newLimitFixture() *limitFixture {
	fx := &limitFixture{verifyFixture: newVerifyFixture(), emitted: time.Minute}
	fx.config.Logs = []LogExpectation{{Name: "log", Daemon: "mon.a", Event: LogClusterWarning, Pattern: `id=`}}
	fx.config.Crashes = []CrashExpectation{{Name: "crash", Daemon: "mon.a"}}
	return fx
}

// log emits a cluster warning whose message is "id=<id>" and tail.
func (fx *limitFixture) log(container, id, tail string) {
	fx.emitted += time.Millisecond
	fx.line(container, fx.emitted, daemonLogLine("cluster", "WRN", "id="+id+tail))
}

func (fx *limitFixture) crash(container, id string) {
	ctr := fx.docker.containers[container]
	ctr.crashes = append(ctr.crashes, id)
}

// numbered returns format for each number below n.
func numbered(n int, format string) []string {
	var ids []string
	for i := range n {
		ids = append(ids, fmt.Sprintf(format, i))
	}
	return ids
}

// A limit never makes an event look absent. An event that a limit drops is
// counted as omitted or covered by a gap, and a check with a gap is never
// clean. Each case reaches one limit of the verifier. The fake engine applies
// no log retention of its own.
func TestVerificationLimitsAccountForEveryEvent(t *testing.T) {
	clean := wantCheck{outcome: VerificationClean}
	for _, tc := range []struct {
		name string
		// setup runs before the activation and emit after it.
		setup         func(*limitFixture)
		emit          func(*limitFixture)
		logs, crashes wantCheck
	}{
		{name: "no limit reached", emit: func(fx *limitFixture) {
			fx.log("mon", "log-1", "")
			fx.log("mon", "log-2", "")
			fx.crash("mon", "crash-1")
		},
			logs:    wantCheck{outcome: VerificationClean, permitted: 2, findings: []string{"mon/log-1", "mon/log-2"}},
			crashes: wantCheck{outcome: VerificationClean, permitted: 1, findings: []string{"mon/crash-1"}}},
		// The lines before the limit are kept and no later one is read. 1024 bytes
		// hold the line of newVerifyFixture (118) and seven of these (121 each).
		{name: "log bytes", setup: func(fx *limitFixture) { fx.config.MaxLogBytes = 1024 }, emit: func(fx *limitFixture) {
			for _, id := range numbered(30, "log-%02d") {
				fx.log("mon", id, "")
			}
		},
			logs: wantCheck{outcome: VerificationIncomplete, permitted: 7, findings: numbered(7, "mon/log-%02d"),
				gaps: []string{"mon.a: the log stream of the window exceeds 1024 bytes"}},
			crashes: clean},
		// A cut line keeps its head, so it is still an event.
		{name: "line length", emit: func(fx *limitFixture) {
			fx.log("mon", "log-before", "")
			fx.log("mon", "log-long", " "+strings.Repeat("x", evidence.MaxLogLine))
			fx.log("mon", "log-after", "")
		},
			logs: wantCheck{outcome: VerificationIncomplete, permitted: 3, findings: []string{"mon/log-before", "mon/log-long", "mon/log-after"},
				truncated: []string{"mon/log-long"}, gaps: []string{"mon.a: 1 log lines are longer than 65536 bytes"}},
			crashes: clean},
		// The whole line was read and matched, so there is no gap.
		{name: "finding text", emit: func(fx *limitFixture) {
			fx.log("mon", "log-short", "")
			fx.log("mon", "log-wide", " "+strings.Repeat("y", 3*maxFindingText))
		},
			logs: wantCheck{outcome: VerificationClean, permitted: 2, findings: []string{"mon/log-short", "mon/log-wide"},
				truncated: []string{"mon/log-wide"}},
			crashes: clean},
		// Unexpected findings are kept first.
		{name: "findings", setup: func(fx *limitFixture) { fx.config.MaxFindings = 3 }, emit: func(fx *limitFixture) {
			for _, id := range numbered(6, "log-p%d") {
				fx.log("mon", id, "")
			}
			for _, id := range numbered(2, "log-u%d") {
				fx.log("osd1", id, "")
			}
		},
			logs: wantCheck{outcome: VerificationUnexpected, permitted: 6, unexpected: 2, omitted: 5,
				findings: []string{"osd1/log-u0", "osd1/log-u1", "mon/log-p0"}},
			crashes: clean},
		{name: "crash records", emit: func(fx *limitFixture) {
			for _, id := range numbered(70, "crash-%02d") {
				fx.crash("osd1", id)
			}
		},
			logs: clean,
			crashes: wantCheck{outcome: VerificationUnexpected, unexpected: 64, findings: numbered(64, "osd1/crash-%02d"),
				gaps: []string{"osd.1: crash directory: 6 metadata files were not accepted"}}},
		{name: "crash record size", emit: func(fx *limitFixture) {
			fx.crash("osd1", "crash-1")
			fx.crash("osd1", "crash-2")
			fx.docker.containers["osd1"].messages = map[string]string{"crash-2": strings.Repeat("z", 70<<10)}
		},
			logs: clean,
			crashes: wantCheck{outcome: VerificationUnexpected, unexpected: 1, findings: []string{"osd1/crash-1"},
				gaps: []string{"osd.1: crash directory: 1 metadata files were not accepted (first: crash-2/meta, larger than 65536 bytes)"}}},
		// The limit applies to the snapshot of the activation and to that of
		// the evaluation.
		{name: "containers", setup: func(fx *limitFixture) { fx.snapshot.Omitted = 2 }, emit: func(fx *limitFixture) { fx.log("mon", "log-1", "") },
			logs: wantCheck{outcome: VerificationIncomplete, permitted: 1, findings: []string{"mon/log-1"},
				gaps: []string{": at activation: 2 containers exceed the container limit", ": 2 containers exceed the container limit"}},
			crashes: wantCheck{outcome: VerificationIncomplete,
				gaps: []string{": at activation: 2 containers exceed the container limit", ": 2 containers exceed the container limit"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newLimitFixture()
			if tc.setup != nil {
				tc.setup(fx)
			}
			v := fx.activate(t)
			tc.emit(fx)
			report := fx.evaluate(t, v)
			tc.logs.compare(t, "logs", report.Logs)
			tc.crashes.compare(t, "crashes", report.Crashes)
		})
	}
}

// The text bound applies to the whole daemon line, envelope included. A line
// at the bound is kept whole and one byte more is cut, so a message of
// maxFindingText bytes is already over the bound.
func TestVerificationFindingTextBoundIsTheWholeLine(t *testing.T) {
	envelope := len(daemonLogLine("cluster", "WRN", ""))
	for _, tc := range []struct {
		name      string
		length    int
		truncated bool
	}{
		{"line at the bound", maxFindingText, false},
		{"line one byte over the bound", maxFindingText + 1, true},
		{"message at the bound", envelope + maxFindingText, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newLimitFixture()
			v := fx.activate(t)
			fx.log("mon", "edge", " "+strings.Repeat("b", tc.length-envelope-len("id=edge ")))
			findings := fx.evaluate(t, v).Logs.Findings
			if len(findings) != 1 || findings[0].Truncated != tc.truncated || len(findings[0].Text) != maxFindingText {
				t.Fatalf("findings %+v, want one of %d bytes with truncated %v", findings, maxFindingText, tc.truncated)
			}
		})
	}
}

// An expectation matches the whole line, also the part that the finding does
// not keep.
func TestVerificationMatchesTextPastTheFindingBound(t *testing.T) {
	fx := newLimitFixture()
	fx.config.Logs[0].Pattern = `tail-marker$`
	v := fx.activate(t)
	fx.log("mon", "log-wide", " "+strings.Repeat("y", 3*maxFindingText)+" tail-marker")
	wantCheck{outcome: VerificationClean, permitted: 1, findings: []string{"mon/log-wide"}, truncated: []string{"mon/log-wide"}}.
		compare(t, "logs", fx.evaluate(t, v).Logs)
}
