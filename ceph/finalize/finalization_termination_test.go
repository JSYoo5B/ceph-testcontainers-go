package finalize

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

func failTermination(fx *finalizationFixture) {
	fx.terminate = func(context.Context) error { fx.event("terminate"); return errors.New("release failed") }
}

func TestFirstTerminationFailure(t *testing.T) {
	for _, kind := range []string{"error", "panic", "late nil", "off"} {
		t.Run(kind, func(t *testing.T) {
			fx := newFinalizationFixture(t, Config{Archive: kind != "off"})
			want := "release failed"
			if kind == "late nil" {
				fx.config.CleanupTimeout = time.Millisecond
				want = context.DeadlineExceeded.Error()
			}
			if kind == "panic" {
				want = "panic: release failed"
			}
			fx.terminate = func(ctx context.Context) error {
				fx.event("terminate")
				switch kind {
				case "panic":
					panic("release failed")
				case "late nil":
					<-ctx.Done()
					return nil
				}
				return errors.New("release failed")
			}
			raw := captureFileFixture(fx, []byte("unread"))
			fx.CaptureWithFile("trace", raw, 128)
			fx.CollectKernelClient(diagnostics.KernelClientTarget{Name: "mapping"})
			fx.Check("check", func(context.Context) error { return nil })
			// Do not race a successful cleanup against the short expiry control.
			if kind != "late nil" {
				fx.Cleanup("client", func(context.Context) error { return nil })
			}
			fx.clusterSecrets = func(context.Context) []string {
				if slices.Contains(fx.events, "terminate") {
					t.Error("post-termination lookup")
				}
				return nil
			}
			fx.run()
			if len(fx.tb.errors) != 1 || !strings.Contains(fx.tb.errors[0], want) || raw.opens != 0 || raw.calls != 1 ||
				!slices.Equal(fx.events, []string{"settle-start-raw", "settle-end-raw", "terminate"}) {
				t.Fatalf("errors %v events %v opens %d", fx.tb.errors, fx.events, raw.opens)
			}
			dirs := fx.archives(t)
			if kind == "off" {
				if len(dirs) != 0 {
					t.Fatal(dirs)
				}
				return
			}
			if len(dirs) != 1 {
				t.Fatal(dirs)
			}
			entries, err := os.ReadDir(dirs[0])
			if err != nil || len(entries) != 1 || entries[0].Name() != "manifest.json" {
				t.Fatalf("files %v %v", entries, err)
			}
			m := readManifest(t, dirs[0])
			if m.Phase != "after-termination" || !m.Final || m.Trigger != (finalizationTrigger{TerminationFailed: true}) ||
				m.Archive.Complete || m.Archive.Error == "" || m.Archive.ClusterClosed != nil || !m.Archive.Retained ||
				len(m.Files) != 0 || len(m.Collectors) != 3 || len(m.Checks) != 1 || len(m.Captures) != 1 || len(m.Cleanups) != len(fx.cleanups) ||
				m.Termination == nil || m.Termination.Error != want {
				t.Fatalf("manifest %+v", m)
			}
			for _, c := range m.Collectors {
				if c.Reported || c.Complete || c.Error == "" || c.StartedAt != nil || c.FinishedAt != nil {
					t.Fatalf("collector %+v", c)
				}
			}
		})
	}
}

func TestTerminationManifestBudget(t *testing.T) {
	const secret = "opaque-value-128"
	fx := newFinalizationFixture(t, Config{Archive: true, Scenario: secret, Diagnostics: diagnostics.Config{RedactValues: []string{secret}}})
	fx.tb.name = secret + strings.Repeat("<", 2048)
	fx.images.Client = strings.Repeat("&", 1<<20)
	fx.terminate = func(context.Context) error { return errors.New("cause " + secret + strings.Repeat("\x01", 1<<20)) }
	for range 2000 {
		fx.Check(secret+strings.Repeat(">", 128), func(context.Context) error { return nil })
	}
	fx.Capture(secret, fx.settler("one", nil, nil))
	fx.Cleanup(secret, func(context.Context) error { return nil })
	for range 40 {
		fx.TrackDebugLevel(nil)
	}
	fx.run()
	dir := fx.archives(t)[0]
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil || len(data) > 1<<20 || !bytes.HasSuffix(data, []byte("\n")) || bytes.Contains(data, []byte(secret)) || strings.Contains(strings.Join(fx.tb.errors, " "), secret) {
		t.Fatalf("unsafe manifest (%d bytes): %v", len(data), err)
	}
	m := readManifest(t, dir)
	if !strings.HasPrefix(m.Termination.Error, "cause [REDACTED]") || !m.Termination.ErrorTruncated || len(m.Checks) == 0 ||
		m.FieldsTruncated != 2 || m.ChecksOmitted == 0 || len(m.Checks)+m.ChecksOmitted != 2000 || len(m.Captures)+m.CapturesOmitted != 1 || len(m.Cleanups)+m.CleanupsOmitted != 1 || m.DebugWindowsOmitted != 40 {
		t.Fatal("lost cause or wrong omission counts")
	}
}

func TestTerminationArchiveStorageFailure(t *testing.T) {
	for _, stage := range []string{"directory", "write", "rename", "earlier attempt"} {
		t.Run(stage, func(t *testing.T) {
			fx := newFinalizationFixture(t, Config{Archive: true})
			failTermination(fx)
			attempts, writes := 0, 0
			fx.config.ArchiveDirectory = ""
			fx.artifactDir = func() (string, bool) {
				attempts++
				if stage == "directory" || stage == "earlier attempt" {
					return filepath.Join(fx.root, "blocked", "private-path"), true
				}
				return fx.root, true
			}
			if err := os.WriteFile(filepath.Join(fx.root, "blocked"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			if stage == "earlier attempt" {
				fx.tb.failed = true
			}
			write := fx.writeFile
			fx.writeFile = func(path string, data []byte) error {
				writes++
				if err := write(path, data); err != nil {
					return err
				}
				if stage == "rename" {
					return os.Mkdir(filepath.Join(filepath.Dir(path), "manifest.json"), 0700)
				}
				return errors.New("private-path")
			}
			fx.run()
			logs := strings.Join(fx.tb.logs, " ")
			if len(fx.tb.errors) != 1 || !strings.Contains(fx.tb.errors[0], "release failed") || attempts != 1 || len(fx.tb.logs) != 1 || !slices.Equal(fx.events, []string{"terminate"}) {
				t.Fatalf("attempts %d errors %v logs %s", attempts, fx.tb.errors, logs)
			}
			if stage == "earlier attempt" {
				if strings.Contains(logs, "after-termination") {
					t.Fatal(logs)
				}
				return
			}
			if strings.Contains(logs, "private-path") || strings.Contains(logs, fx.root) || !strings.Contains(logs, "after-termination") {
				t.Fatal(logs)
			}
			if stage != "directory" {
				tmp, _ := filepath.Glob(filepath.Join(fx.root, "*", ".manifest.json.tmp"))
				if writes != 1 || len(tmp) != 0 || !strings.Contains(logs, "could not publish") {
					t.Fatalf("writes %d temporary %v logs %s", writes, tmp, logs)
				}
			}
		})
	}
}

func TestTerminationKeepsEarlierTrigger(t *testing.T) {
	for _, kind := range []string{"assertion", "check", "capture", "cleanup"} {
		t.Run(kind, func(t *testing.T) {
			fx := newFinalizationFixture(t, Config{Archive: true})
			failTermination(fx)
			fail := func(context.Context) error { return errors.New("earlier") }
			var want finalizationTrigger
			phase := "before-cleanup"
			switch kind {
			case "assertion":
				fx.tb.Errorf("earlier")
				want.TestFailed = true
			case "check":
				fx.Check("check", fail)
				want.CheckFailed = true
			case "capture":
				fx.Capture("capture", fx.settler("one", nil, errors.New("earlier")))
				want.CaptureFailed = true
			case "cleanup":
				fx.Cleanup("cleanup", fail)
				want.CleanupFailed = true
				phase = "after-cleanup"
			}
			fx.run()
			dirs := fx.archives(t)
			if len(dirs) != 1 || len(fx.tb.errors) != 2 {
				t.Fatalf("%v %v", dirs, fx.tb.errors)
			}
			m := readManifest(t, dirs[0])
			if !m.Final || !m.Archive.Complete || m.Phase != phase || m.Trigger != want || m.Termination.Error != "release failed" || len(m.Files) != 2 {
				t.Fatalf("%+v", m)
			}
		})
	}
}

func TestTerminationOrderOnSharedTest(t *testing.T) {
	for _, order := range []string{"ab", "ba", "independent"} {
		t.Run(order, func(t *testing.T) {
			a := newFinalizationFixture(t, Config{Archive: true})
			b := newFinalizationFixture(t, Config{Archive: true, ArchiveDirectory: a.root})
			a.cluster, b.cluster = "sharedprefix-a", "sharedprefix-b"
			failTermination(a)
			failTermination(b)
			if order == "independent" {
				a.run()
				b.run()
			} else {
				b.t = a.tb
				first, last := a, b
				if order == "ba" {
					first, last = b, a
				}
				a.tb.Cleanup(first.finalize)
				last.tb = a.tb
				last.run()
			}
			dirs := a.archives(t)
			if len(dirs) != 2 {
				t.Fatal(dirs)
			}
			seen := map[string]bool{}
			for _, dir := range dirs {
				m := readManifest(t, dir)
				var fx *finalizationFixture
				switch m.Cluster {
				case a.cluster:
					fx = a
				case b.cluster:
					fx = b
				default:
					t.Fatal(m.Cluster)
				}
				first := order == "independent" || (order == "ab" && fx == b) || (order == "ba" && fx == a)
				if seen[m.Execution.ID] || m.Trigger.TerminationFailed != first || m.Trigger.TestFailed == first || (len(fx.events) == 1) != first || m.Termination.Error != "release failed" {
					t.Fatalf("%+v %v", m.Trigger, fx.events)
				}
				seen[m.Execution.ID] = true
			}
		})
	}
}

func TestTerminationAfterDeadlineSnapshot(t *testing.T) {
	fx, _ := deadlineFixture(t, Config{Archive: true}, time.Now().Add(time.Hour))
	failTermination(fx)
	fx.armDeadline()
	<-fx.deadlineDone
	dir := fx.archives(t)[0]
	path := filepath.Join(dir, "manifest.json")
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	fx.run()
	dirs := fx.archives(t)
	now, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(old, now) || len(dirs) != 2 || len(fx.events) != 3 {
		t.Fatalf("snapshot changed or recollected: %v %v", dirs, fx.events)
	}
	for _, d := range dirs {
		if d != dir && !readManifest(t, d).Trigger.TerminationFailed {
			t.Fatal(d)
		}
	}
}

func TestTerminationArtifactRetention(t *testing.T) {
	// Keep the intentional failure on the recorder, but use the running
	// test's actual ArtifactDir and flag.
	fx := newFinalizationFixture(t, Config{Archive: true})
	real, err := newFinalization(t, Config{})
	if err != nil {
		t.Fatal(err)
	}
	fx.config.ArchiveDirectory = ""
	fx.artifactDir = real.artifactDir
	failTermination(fx)
	fx.run()
	dirs, err := filepath.Glob(filepath.Join(t.ArtifactDir(), "ceph-*"))
	if err != nil || len(dirs) != 1 {
		t.Fatalf("%v %v", dirs, err)
	}
	m := readManifest(t, dirs[0])
	if m.Archive.Retained != (flag.Lookup("test.artifacts").Value.String() == "true") || !m.Trigger.TerminationFailed {
		t.Fatal(m.Archive)
	}
	t.Logf("termination manifest retained=%t", m.Archive.Retained)
}
