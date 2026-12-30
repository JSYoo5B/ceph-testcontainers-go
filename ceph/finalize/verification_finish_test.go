package finalize

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	mobycl "github.com/moby/moby/client"
)

func startPhase(t *testing.T, fx *finalizationFixture, config VerificationConfig) *Verification {
	t.Helper()
	v, err := fx.Verify(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestFinishRetainsIndependentPhaseEvidence(t *testing.T) {
	fx, source := verifyFinalization(t, Config{Archive: true})
	const secret = "opaque-phase-value"
	policy := VerificationConfig{Name: "early", ArchiveLogs: true, RedactValues: []string{secret}, MaxFindings: 1, MaxLogBytes: 1024,
		Logs:    []LogExpectation{{Name: "first", Required: true, MaxCount: 1, Pattern: "early-warning"}, {Name: "others", Pattern: "warning"}},
		Crashes: []CrashExpectation{{Name: "known", Daemon: "osd.0"}}}
	early := startPhase(t, fx, policy)
	for range 2 {
		source.line("osd0", time.Minute*2, daemonLogLine("cluster", "WRN", "early-warning "+secret))
	}
	source.docker.containers["osd0"].crashes = append(source.docker.containers["osd0"].crashes, "early-crash")
	original, err := early.Finish(t.Context())
	if err != nil || original.Outcome != VerificationClean || original.Logs.OmittedFindings != 1 || original.Logs.Expectations[0].Matched != 1 || original.Logs.Expectations[1].Matched != 1 {
		t.Fatalf("early: %+v %v", original, err)
	}
	saved, err := json.MarshalIndent(original, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	original.Sources[1].BaselineCrashes[0] = "edited"
	original.Sources[0].Name = "edited"
	original.LogExpectations[0].Name = "edited"
	original.CrashExpectations[0].Name = "edited"
	original.Notes[0] = "edited"
	original.logLines[0].Text = "edited"
	for _, c := range []*VerificationCheck{&original.Logs, &original.Crashes} {
		c.Expectations[0].Name = "edited"
		c.Findings[0].Text = "edited"
	}
	original.Outcome = VerificationUnexpected
	source.docker.clock = verifyStart.Add(12 * time.Minute)
	source.docker.containers["osd0"].restarts++
	source.line("osd0", 11*time.Minute, "unobserved")
	policy.Name = "later"
	policy.Logs = []LogExpectation{{Name: "later", Required: true, Pattern: "later-warning"}}
	later := startPhase(t, fx, policy)
	source.docker.clock = verifyStart.Add(20 * time.Minute)
	source.line("osd0", 14*time.Minute, daemonLogLine("cluster", "WRN", "later-warning "+secret))
	last, err := later.Finish(t.Context())
	if err != nil || last.Outcome != VerificationClean || !last.Window.StartedAt.After(original.Window.EndedAt) ||
		last.Sources[1].RestartCount != 1 || last.Logs.Permitted != 1 || last.Crashes.Permitted != 0 ||
		!slices.Contains(last.Sources[1].BaselineCrashes, "early-crash") {
		t.Fatalf("later: %+v %v", last, err)
	}
	source.docker.containers["osd0"].removed = true
	for _, read := range []func(context.Context) (*VerificationReport, error){early.Evaluate, early.Finish} {
		r, err := read(t.Context())
		if err != nil || r.Outcome != VerificationClean || r.Window != original.Window || r.logLines[0].Text == "edited" {
			t.Fatalf("early result changed: %+v %v", r, err)
		}
	}
	fx.tb.Errorf("later assertion")
	fx.run()
	dir := fx.archives(t)[0]
	m := readManifest(t, dir)
	if len(fx.tb.errors) != 1 || !m.Trigger.TestFailed || len(m.Files) != 6 || len(m.Checks) != 2 || !m.Final || m.Termination.Error != "" {
		t.Fatalf("manifest %+v errors %v", m, fx.tb.errors)
	}
	for _, name := range []string{"verification-1-early", "verification-2-later"} {
		for _, suffix := range []string{".json", "-logs.jsonl"} {
			data, err := os.ReadFile(filepath.Join(dir, name+suffix))
			if err != nil || len(data) != manifestFileBytes(m, name+suffix) {
				t.Fatalf("%s %v", name, err)
			}
			text := string(data)
			if name == "verification-1-early" && suffix == ".json" && text != string(saved)+"\n" {
				t.Fatal("early report changed")
			}
			if strings.Contains(text, secret) || strings.Contains(text, "edited") || strings.Contains(text, "unobserved") || !strings.Contains(text, "[REDACTED]") ||
				strings.Contains(text, "early-warning") != strings.HasSuffix(name, "early") || strings.Contains(text, "later-warning") != strings.HasSuffix(name, "later") {
				t.Fatalf("phase evidence mixed in %s%s", name, suffix)
			}
		}
	}
}

func TestFinishFailuresStillRunCleanup(t *testing.T) {
	for _, kind := range []string{"unavailable", "truncated", "unexpected with gaps", "canceled", "evaluation error"} {
		t.Run(kind, func(t *testing.T) {
			fx, source := verifyFinalization(t, Config{Archive: true})
			config := VerificationConfig{Name: "phase", ArchiveLogs: true, MaxLogBytes: 1024}
			if kind == "unexpected with gaps" {
				config.Logs = []LogExpectation{{Name: "absent", Required: true, Pattern: "missing"}}
			}
			v := startPhase(t, fx, config)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch kind {
			case "canceled":
				cancel()
			case "truncated":
				source.line("osd0", time.Minute*3, strings.Repeat("x", 2048))
			case "evaluation error":
				v.baseline = nil
			default:
				source.docker.containers["osd0"].removed = true
			}
			first, err := v.Finish(ctx)
			source.docker.containers["osd0"].removed = false
			if kind == "evaluation error" {
				if first != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
					t.Fatalf("%+v %v", first, err)
				}
				if err := v.activate(t.Context()); err != nil {
					t.Fatal(err)
				}
				if _, again := v.Finish(t.Context()); again != err {
					t.Fatal("settled error lost")
				}
			} else {
				want := VerificationIncomplete
				if kind == "unexpected with gaps" {
					want = VerificationUnexpected
				}
				if err != nil || first.Outcome != want || len(first.Logs.Gaps) == 0 {
					t.Fatalf("%+v %v", first, err)
				}
				first.Logs.Gaps[0].Reason = "edited"
				if len(first.Crashes.Gaps) > 0 {
					first.Crashes.Gaps[0].Reason = "edited"
				}
			}
			fx.Cleanup("client", func(context.Context) error { fx.event("client"); return nil })
			fx.run()
			m := readManifest(t, fx.archives(t)[0])
			if len(fx.tb.errors) != 1 || !m.Trigger.CheckFailed || len(m.Checks) != 1 || !slices.Equal(fx.events[len(fx.events)-2:], []string{"client", "terminate"}) {
				t.Fatalf("%v %v", fx.events, fx.tb.errors)
			}
			if first != nil {
				report := fx.verificationReports[0]
				if len(fx.verificationReports) != 1 || len(m.Files) != 4 || report.Outcome != first.Outcome || strings.Contains(gapReasons(report.Logs)+gapReasons(report.Crashes), "edited") {
					t.Fatal("settled gaps lost")
				}
				if kind == "truncated" {
					data, err := os.ReadFile(filepath.Join(fx.archives(t)[0], "verification-1-phase-logs.jsonl"))
					if err != nil || !strings.Contains(string(data), `"truncated":true`) || report.Sources[1].LogBytes != 1024 {
						t.Fatalf("truncation missing: %v", err)
					}
				}
			}
		})
	}
}

// Gate the engine clock, after admission, to distinguish a waiting caller
// from the operation that actually sampled the window.
type gatedVerificationClock struct {
	verificationDocker
	entered, release chan struct{}
	samples          atomic.Int32
}

func (d *gatedVerificationClock) Info(ctx context.Context, opts mobycl.InfoOptions) (mobycl.SystemInfoResult, error) {
	if d.samples.Add(1) == 1 {
		close(d.entered)
		<-d.release
	}
	return d.verificationDocker.Info(ctx, opts)
}

const deadlineSecret = "opaque-deadline-value"

func TestBeforeDeadlineArchivesOnlyFinishedWindows(t *testing.T) {
	for _, operation := range []string{"Finish", "Evaluate"} {
		t.Run(operation, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx, source := verifyFinalization(t, Config{Archive: true})
				early := startPhase(t, fx, VerificationConfig{Name: "early", ArchiveLogs: true, RedactValues: []string{deadlineSecret}})
				open := startPhase(t, fx, VerificationConfig{Name: "open"})
				busy := startPhase(t, fx, VerificationConfig{Name: "busy", ArchiveLogs: true})
				last := startPhase(t, fx, VerificationConfig{Name: "last"})
				source.docker.clock = verifyStart.Add(20 * time.Minute)
				source.line("mon", 2*time.Minute, daemonLogLine("cluster", "WRN", "early warning "+deadlineSecret))
				// Finish out of activation order. A preview is still open.
				if r, err := last.Finish(t.Context()); err != nil || r.Outcome != VerificationClean {
					t.Fatalf("last: %+v %v", r, err)
				}
				if r, err := early.Finish(t.Context()); err != nil || r.Outcome != VerificationUnexpected {
					t.Fatalf("early: %+v %v", r, err)
				}
				if _, err := open.Evaluate(t.Context()); err != nil {
					t.Fatal(err)
				}
				var reads atomic.Int32
				open.docker = func(context.Context) (verificationDocker, func(), error) {
					reads.Add(1)
					return source.docker, func() {}, nil
				}
				gate := &gatedVerificationClock{verificationDocker: source.docker, entered: make(chan struct{}), release: make(chan struct{})}
				busy.docker = func(context.Context) (verificationDocker, func(), error) { return gate, func() {}, nil }
				read := busy.Finish
				if operation == "Evaluate" {
					read = busy.Evaluate
				}
				go func() {
					if _, err := read(t.Context()); err != nil {
						t.Error(err)
					}
				}()
				<-gate.entered
				done := make(chan struct{})
				go func() {
					defer close(done)
					fx.archiveBeforeDeadline(time.Now().Add(time.Hour))
				}()
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Error("archive waited for a running window")
				}
				close(gate.release)
				synctest.Wait()
				if reads.Load() != 0 || fx.tb.Failed() || len(fx.archives(t)) != 1 {
					t.Fatalf("open reads %d, failures %v, archives %v", reads.Load(), fx.tb.errors, fx.archives(t))
				}
				dir := fx.archives(t)[0]
				before := readManifest(t, dir)
				if before.Phase != "before-deadline" || !before.Archive.Complete || before.Final ||
					len(before.Checks) != 0 || len(before.Files) != 5 || manifestFileBytes(before, "verification-2-last.json") <= 0 {
					t.Fatalf("deadline manifest %+v", before)
				}
				saved := readDeadlineEvidence(t, dir, before)
				fx.run()
				dirs := fx.archives(t)
				if len(dirs) != 2 || len(fx.tb.errors) != 1 || !strings.Contains(fx.tb.errors[0], "verification early") || reads.Load() != 1 {
					t.Fatalf("archives %v failures %v open reads %d", dirs, fx.tb.errors, reads.Load())
				}
				later := dirs[0]
				if later == dir {
					later = dirs[1]
				}
				after := readManifest(t, later)
				if after.Phase != "before-cleanup" || !after.Archive.Complete || !after.Final ||
					!after.Trigger.CheckFailed || len(after.Checks) != 4 || len(after.Files) != 8 {
					t.Fatalf("final manifest %+v", after)
				}
				for _, name := range []string{"verification-2-open.json", "verification-3-busy.json", "verification-3-busy-logs.jsonl", "verification-4-last.json"} {
					if manifestFileBytes(after, name) < 0 {
						t.Fatalf("missing %s", name)
					}
				}
				if !slices.Equal(saved, readDeadlineEvidence(t, dir, before)) || !reflect.DeepEqual(readManifest(t, dir), before) ||
					!slices.Equal(saved, readDeadlineEvidence(t, later, after)) {
					t.Fatal("settled evidence or before-deadline manifest changed")
				}
			})
		})
	}
}

func readDeadlineEvidence(t *testing.T, dir string, manifest finalizationManifest) []string {
	t.Helper()
	var evidence []string
	for _, name := range []string{"verification-1-early.json", "verification-1-early-logs.jsonl"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || len(data) != manifestFileBytes(manifest, name) ||
			strings.Contains(string(data), deadlineSecret) || !strings.Contains(string(data), "early warning [REDACTED]") {
			t.Fatalf("missing or unmasked evidence in %s: %v", name, err)
		}
		evidence = append(evidence, string(data))
	}
	return evidence
}

func TestFinishAdmission(t *testing.T) {
	for _, winner := range []string{"finish", "automatic", "evaluate", "expired check", "canceled read"} {
		t.Run(winner, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx, source := verifyFinalization(t, Config{Archive: true, CheckTimeout: time.Minute})
				v := startPhase(t, fx, VerificationConfig{Name: "race"})
				gate := &gatedVerificationClock{verificationDocker: source.docker, entered: make(chan struct{}), release: make(chan struct{})}
				v.docker = func(context.Context) (verificationDocker, func(), error) { return gate, func() {}, nil }
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var first, again, observed *VerificationReport
				var firstErr, againErr, observeErr error
				switch winner {
				case "automatic":
					go fx.run()
				case "evaluate":
					go func() { first, firstErr = v.Evaluate(ctx) }()
				default:
					go func() { first, firstErr = v.Finish(ctx) }()
				}
				<-gate.entered
				canceled, stop := context.WithCancel(ctx)
				stop()
				if _, err := v.Finish(canceled); !errors.Is(err, context.Canceled) {
					t.Fatalf("waiter %v", err)
				}
				go func() { again, againErr = v.Finish(t.Context()) }()
				if winner != "automatic" && winner != "evaluate" {
					go func() { observed, observeErr = v.Evaluate(t.Context()) }()
					go fx.run()
				}
				synctest.Wait()
				if winner == "expired check" {
					time.Sleep(61 * time.Second)
					synctest.Wait()
				}
				if winner == "canceled read" {
					cancel()
				}
				if len(fx.events) > 0 {
					t.Fatal("teardown overtook active read")
				}
				close(gate.release)
				synctest.Wait()
				if winner == "evaluate" {
					fx.run()
				}
				wantSamples := int32(1)
				if winner == "evaluate" {
					wantSamples = 2
				}
				if gate.samples.Load() != wantSamples || len(fx.verificationReports) != 1 || !slices.Contains(fx.events, "terminate") {
					t.Fatalf("samples %d reports %d events %v", gate.samples.Load(), len(fx.verificationReports), fx.events)
				}
				if winner == "automatic" {
					if !errors.Is(againErr, ceph.ErrInvalidRequest) || fx.tb.failed {
						t.Fatalf("late finish %v, %v", againErr, fx.tb.errors)
					}
					return
				}
				if firstErr != nil || againErr != nil || observeErr != nil || !reflect.DeepEqual(again, fx.verificationReports[0]) || (winner != "evaluate" && (!reflect.DeepEqual(first, again) || !reflect.DeepEqual(observed, again))) {
					t.Fatalf("settlements differ: %v %v %v", firstErr, againErr, observeErr)
				}
				if fx.tb.failed != (winner == "expired check" || winner == "canceled read") {
					t.Fatalf("check failures %v", fx.tb.errors)
				}
			})
		})
	}
}
