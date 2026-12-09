//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"strings"
	"testing"
)

// The controller's judgement on substituted observations: a retained or
// unreadable resource, an absent checkpoint, a different exit or a rescue
// never passes as a released owner.
func TestProcessInterruptionJudgementRejectsFalseCleanResults(t *testing.T) {
	owned := interruptionResources{Containers: []string{"c1"}, Networks: []string{"n1"}, Volumes: []string{"tc-ceph-run-1"}}
	for _, test := range []struct {
		name string
		last interruptionObservation
		want interruptionVerdict
	}{
		{"all released", interruptionObservation{}, interruptionReleased},
		{"container retained", interruptionObservation{Session: interruptionResources{Containers: []string{"c1"}}}, interruptionRetained},
		{"only the volume retained", interruptionObservation{Session: interruptionResources{Volumes: []string{"tc-ceph-run-1"}}}, interruptionRetained},
		{"only the network retained", interruptionObservation{Recorded: interruptionResources{Networks: []string{"n1"}}}, interruptionRetained},
		{"label removed but identity kept", interruptionObservation{Recorded: interruptionResources{Containers: []string{"c1"}}}, interruptionRetained},
		{"inspection failed", interruptionObservation{Err: "Cannot connect to the Docker daemon"}, interruptionUnknown},
		{"inspection failed with nothing listed", interruptionObservation{Err: "permission denied"}, interruptionUnknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got, _ := judgeInterruptionResources(test.last); got != test.want {
				t.Fatalf("verdict %s, want %s", got, test.want)
			}
		})
	}

	good := func(termination string) interruptionOutcome {
		return interruptionOutcome{Case: termination, Checkpoint: "ready", Reached: true, Session: "s1",
			ExitCode: interruptionExitCode[termination], Output: interruptionExitText[termination] + " 4m0s",
			Owned: owned, Verdict: interruptionReleased}
	}
	for _, termination := range []string{"sigkill", "timeout", "panic"} {
		if err := qualifyInterruption(termination, good(termination)); err != nil {
			t.Fatalf("%s: a released owner is refused: %v", termination, err)
		}
	}
	for _, test := range []struct {
		name, termination, want string
		change                  func(*interruptionOutcome)
	}{
		{"absent checkpoint", "sigkill", "was not reached", func(o *interruptionOutcome) { o.Reached = false }},
		{"preparation failure exit", "sigkill", "exit 1", func(o *interruptionOutcome) { o.ExitCode = 1 }},
		{"clean exit", "timeout", "exit 0", func(o *interruptionOutcome) { o.ExitCode = 0 }},
		{"timeout without the runtime's report", "timeout", "did not report", func(o *interruptionOutcome) { o.Output = "FAIL" }},
		{"panic in place of a timeout", "timeout", "panicked instead", func(o *interruptionOutcome) {
			o.Output += "\npanic: " + interruptionPanicText
		}},
		{"retained resource", "panic", "resources retained", func(o *interruptionOutcome) { o.Verdict = interruptionRetained }},
		{"unknown inventory", "sigkill", "resources unknown", func(o *interruptionOutcome) { o.Verdict = interruptionUnknown }},
		{"controller rescue", "sigkill", "removed leftovers", func(o *interruptionOutcome) { o.Rescued = true }},
		{"victim cleanup ran", "sigkill", "cleanup ran", func(o *interruptionOutcome) { o.CleanupRan = true }},
		{"cleanup then panic", "panic", "cleanup ran", func(o *interruptionOutcome) { o.CleanupRan = true }},
		{"no volume at the checkpoint", "sigkill", "did not hold", func(o *interruptionOutcome) { o.Owned.Volumes = nil }},
		{"nothing recorded", "sigkill", "no owned resource", func(o *interruptionOutcome) { o.Owned = interruptionResources{} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			outcome := good(test.termination)
			test.change(&outcome)
			err := qualifyInterruption(test.termination, outcome)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("qualification error %v, want one naming %q", err, test.want)
			}
		})
	}

	if err := distinctInterruptionSessions([]string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	for _, sessions := range [][]string{{"a", "a"}, {"a", ""}} {
		if distinctInterruptionSessions(sessions) == nil {
			t.Fatalf("sessions %v were accepted as distinct", sessions)
		}
	}
	bystander := interruptionResources{Containers: []string{"b1"}, Networks: []string{"bn"}, Volumes: []string{"bv"}}
	if missing := survivingBystander(bystander, bystander); len(missing) != 0 {
		t.Fatalf("an intact bystander is reported missing: %v", missing)
	}
	if missing := survivingBystander(bystander, interruptionResources{Containers: []string{"b1"}, Networks: []string{"bn"}}); len(missing) != 1 || missing[0] != "volume bv" {
		t.Fatalf("a removed bystander volume: %v", missing)
	}
}
