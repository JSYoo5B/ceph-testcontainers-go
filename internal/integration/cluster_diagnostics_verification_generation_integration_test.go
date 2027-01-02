package integration_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// TestVerificationGenerationRestart observes a native restart between
// activation and evaluation. Deterministic unit tests cover transitions during
// evidence reads; this scenario does not claim to reproduce those race windows.
func TestVerificationGenerationRestart(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) { testGenerationRestart(t, mode.Host) })
	}
}

func testGenerationRestart(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	config := ceph.ClusterConfig{}.WithOSDCount(1).WithPoolDefaults(1, 1).WithPools(ceph.PoolConfig{Name: "phase", Application: "rados", Replicas: 1, MinSize: 1, PGNum: 8})
	cluster, err := ceph.Run(ctx, image, append(opts, ceph.WithClusterConfig(config))...)
	recorder := &jsonFileFinalizer{TB: t}
	var finalization *finalize.Finalization
	var owned []string
	want := map[string]finalize.VerificationOutcome{}
	if cluster != nil {
		var registerErr error
		finalization, registerErr = finalize.TerminateOnCleanup(recorder, cluster, finalize.Config{Scenario: "verification-generation-restart"})
		if cluster.Container != nil {
			owned = append(owned, cluster.GetContainerID())
		}
		t.Cleanup(func() {
			if len(owned) != 0 {
				verificationAssertRemoved(t, owned)
			}
		})
		if registerErr != nil {
			cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancelCleanup()
			if err := cluster.Terminate(cleanupCtx); err != nil {
				t.Errorf("terminate cluster after finalization registration failed: %v", err)
			}
			t.Fatal(registerErr)
		}
		t.Cleanup(func() {
			recorder.finalize()
			expectRestartVerification(t, recorder.failures(), want)
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	owned = append(owned, clusteraccess.ControlContainer(t, cluster).GetContainerID())
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		owned = append(owned, mgr.GetContainerID())
	}
	osd := clusteraccess.OSDs(t, cluster)[0]
	owned = append(owned, osd.GetContainerID())
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	client := harness.ToolkitContainer(t, cluster)
	owned = append(owned, client.GetContainerID())
	const payload = "before-restart"
	if err := client.CopyToContainer(ctx, []byte(payload), "/tmp/phase", 0600); err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, client, "timeout", "60", "rados", "-p", "phase", "put", "sentinel", "/tmp/phase")
	engine, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = engine.Close() }()
	inspect := func() jsonFileGeneration {
		g, err := jsonFileInspect(ctx, engine.Client, osd.GetContainerID())
		if err != nil || g.StartedAt == "" || g.LogDriver != "json-file" || g.MaxSize != "" {
			t.Fatalf("OSD generation %+v: %v", g, err)
		}
		return g
	}
	old := inspect()
	// Keep the OSD registered during the restart so verification can isolate
	// the evidence gap caused by the container generation change.
	nodown, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoDown, true)
	if nodown != nil {
		finalization.Cleanup("restore nodown", nodown.Restore)
	}
	if err != nil {
		t.Fatal(err)
	}
	const marker = "verification-recovery-only"
	phase := func(name string, required bool) *finalize.Verification {
		t.Helper()
		warning := finalize.LogExpectation{Name: "recovery-warning", Daemon: "mon.a", Event: finalize.LogClusterWarning, Pattern: marker, Required: required}
		rules := append([]finalize.LogExpectation{warning}, restartHealthWarnings(name == "restart" || name == "interrupted")...)
		v, err := finalization.Verify(ctx, finalize.VerificationConfig{Name: name, Logs: rules})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	verification := phase("restart", false)
	interrupted := phase("interrupted", false)
	warmup := phase("warmup", false)
	wrong := phase("wrong-phase", true)
	early := finishRestartPhase(t, ctx, warmup, old, finalize.VerificationClean)
	missing := finishRestartPhase(t, ctx, wrong, old, finalize.VerificationUnexpected)
	if missing.Logs.Expectations[0].Matched != 0 || len(missing.Logs.Gaps)+len(missing.Crashes.Gaps) != 0 {
		t.Fatalf("wrong phase: %+v", missing)
	}
	want["wrong-phase"] = finalize.VerificationUnexpected
	before, err := verification.Evaluate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Logs.Gaps) != 0 || len(before.Crashes.Gaps) != 0 {
		t.Fatalf("unchanged generation has coverage gaps: logs=%v crashes=%v", before.Logs.Gaps, before.Crashes.Gaps)
	}
	grace := 5 * time.Second
	if err := osd.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if err := osd.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	current := inspect()
	if current.ContainerID != old.ContainerID || current.StartedAt == old.StartedAt {
		t.Fatalf("restart not observed: %+v -> %+v", old, current)
	}
	verificationWaitOSDUp(t, ctx, cluster, true)
	if got := harness.ExecOutput(t, ctx, client, "timeout", "60", "rados", "-p", "phase", "get", "sentinel", "-"); got != payload {
		t.Fatalf("read after restart: %q", got)
	}
	during := finishRestartPhase(t, ctx, interrupted, old, finalize.VerificationIncomplete)
	requireRestartGaps(t, during)
	want["interrupted"] = finalize.VerificationIncomplete
	after, err := verification.Evaluate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	requireRestartGaps(t, after)
	want["restart"] = finalize.VerificationIncomplete

	recovery := phase("recovery", true)
	command := `{"prefix":"log","level":"warn","logtext":["` + marker + `"]}`
	harness.ExecOutput(t, ctx, cluster.Container, "python3", "-c", jsonFileMonCommands, command)
	monID := clusteraccess.Monitors(t, cluster)[0].GetContainerID()
	// Observe the real WRN on the engine before closing the second window.
	wait, cancelWait := context.WithTimeout(ctx, 2*time.Minute)
	defer cancelWait()
	var stamp time.Time
	for stamp.IsZero() {
		lines, _, err := jsonFileReadEngineLog(wait, engine.Client, monID)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := jsonFileRawLines(lines, []string{marker})
		if stamps := raw[marker].Stamps["WRN"]; len(stamps) > 0 {
			stamp = stamps[0]
			break
		}
		select {
		case <-wait.Done():
			t.Fatal("no recovery warning in Docker log")
		case <-time.After(500 * time.Millisecond):
		}
	}
	late := finishRestartPhase(t, ctx, recovery, current, finalize.VerificationClean)
	if !late.Window.StartedAt.After(early.Window.EndedAt) || !late.Window.StartedAt.After(missing.Window.EndedAt) ||
		stamp.Before(late.Window.StartedAt) || stamp.After(late.Window.EndedAt) || late.Logs.Expectations[0].Matched == 0 {
		t.Fatalf("recovery warning %v outside %+v or missing: %+v", stamp, late.Window, late.Logs)
	}
	again, err := wrong.Evaluate(ctx)
	if err != nil || again.Window != missing.Window || again.Logs.Expectations[0].Matched != 0 || again.Outcome != finalize.VerificationUnexpected {
		t.Fatalf("later warning changed the early result: %+v %v", again, err)
	}
	t.Logf("OSD %s %s -> %s, recovered bytes verified, unobserved engine interval %s to %s, recovery warning %s", old.LogDriver, old.StartedAt, current.StartedAt, early.Window.EndedAt, late.Window.StartedAt, stamp)
}

func requireRestartGaps(t *testing.T, after *finalize.VerificationReport) {
	t.Helper()
	for name, gaps := range map[string][]finalize.VerificationGap{"logs": after.Logs.Gaps, "crashes": after.Crashes.Gaps} {
		found := false
		for _, gap := range gaps {
			if gap.Source == "osd.0" && strings.Contains(gap.Reason, "generation") {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s has no restart coverage gap: %v", name, gaps)
		}
	}
	if after.Outcome != finalize.VerificationIncomplete {
		t.Fatalf("restarted activation source reported %s, want incomplete: logs=%+v crashes=%+v", after.Outcome, after.Logs.Findings, after.Crashes.Findings)
	}
}

func finishRestartPhase(t *testing.T, ctx context.Context, v *finalize.Verification, g jsonFileGeneration, want finalize.VerificationOutcome) *finalize.VerificationReport {
	t.Helper()
	report, err := v.Finish(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.Outcome != want {
		t.Fatalf("%s: want %s, got %s logs=%+v crashes=%+v", report.Name, want, report.Outcome, report.Logs, report.Crashes)
	}
	for _, source := range report.Sources {
		if source.Source == "osd.0" && source.ContainerID == g.ContainerID && source.StartedAt == g.StartedAt && source.RestartCount == g.RestartCount {
			return report
		}
	}
	t.Fatalf("%s: missing activation generation %+v: %+v", report.Name, g, report.Sources)
	return nil
}

// Each negative control must fail exactly once, with no unrelated failures.
func expectRestartVerification(t *testing.T, failures []string, want map[string]finalize.VerificationOutcome) {
	t.Helper()
	for _, failure := range failures {
		found := false
		for name, outcome := range want {
			prefix := fmt.Sprintf("ceph finalization check verification %s: post-test verification %s: %s; ", name, name, outcome)
			if strings.HasPrefix(failure, prefix) {
				delete(want, name)
				found = true
				break
			}
		}
		if !found {
			t.Errorf("unexpected finalization failure: %s", failure)
		}
	}
	if len(want) > 0 {
		t.Errorf("missing checks: %v", want)
	}
}
