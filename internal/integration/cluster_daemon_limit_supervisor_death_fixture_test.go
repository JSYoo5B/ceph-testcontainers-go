package integration_test

import (
	_ "embed"
	"os/exec"
	"testing"
)

// limitOrphanCases runs orphan of limitOrphanScript against a process table in
// memory: it signals no real process. A pidfd is the process object itself.
//
//go:embed scripts/limit_orphan_cases.py
var limitOrphanCases string

// TestLimitOrphanSignalsOnlyTheIdentifiedProcesses kills only the supervisor of
// the stopped command, and continues the command without a kill when the
// supervisor ends or its PID is reused at any step.
func TestLimitOrphanSignalsOnlyTheIdentifiedProcesses(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(python, "-I", "-c", limitOrphanCases, limitOrphanScript).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}
