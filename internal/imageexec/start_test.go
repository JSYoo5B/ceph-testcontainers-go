package imageexec

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moby/moby/api/types/container"
)

func TestMissingExecutableRequiresRuntimeExecEvidence(t *testing.T) {
	for _, text := range []string{`exec: "sleep": executable file not found in $PATH`, `unable to start container process: exec: "/bin/sleep": stat /bin/sleep: no such file or directory`} {
		if !MissingExecutable(errors.New(text)) {
			t.Fatalf("missing entrypoint unrecognized: %s", text)
		}
	}
	for _, text := range []string{"manifest unknown", "no such file or directory", "volume mount: no such file or directory", "registry unauthorized", "OCI runtime create failed: operation not permitted"} {
		if MissingExecutable(errors.New(text)) {
			t.Fatalf("unrelated failure judged as a missing executable: %s", text)
		}
	}
	if MissingExecutable(nil) {
		t.Fatal("nil error judged missing")
	}
}

// initContainer supplies recorded container state/logs to check that an
// init failure is conclusive only with the corresponding stopped exit state.
//
//testdouble:unit-substitute
type initContainer struct {
	state   *container.State
	text    string
	failure error
}

func (c initContainer) Inspect(context.Context) (*container.InspectResponse, error) {
	return &container.InspectResponse{State: c.state}, c.failure
}

func (c initContainer) Logs(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(c.text)), c.failure
}

func TestContainerFailureRequiresStoppedInitExecEvidence(t *testing.T) {
	fatal := "[FATAL tini (7)] exec sleep failed: No such file or directory"
	for _, test := range []struct {
		state *container.State
		text  string
		want  bool
	}{
		{&container.State{ExitCode: 127}, fatal, true},
		{&container.State{Running: true, ExitCode: 127}, fatal, false},
		{&container.State{ExitCode: 1}, fatal, false},
		{&container.State{ExitCode: 127}, "No such file or directory", false},
		{&container.State{ExitCode: 127}, "[FATAL tini (7)] exec sleep failed: Permission denied", false},
		{nil, fatal, false},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
		defer cancel()
		if got := ContainerFailure(ctx, initContainer{state: test.state, text: test.text}); got != test.want {
			t.Fatalf("state=%+v text=%q got=%t", test.state, test.text, got)
		}
	}
	if ContainerFailure(t.Context(), initContainer{state: &container.State{ExitCode: 127}, text: fatal, failure: errors.New("transport unavailable")}) {
		t.Fatal("transport failure proved missing entrypoint")
	}
}

// initTransition replays Docker inspection snapshots and log availability.
// It substitutes only the race between container start, init exit and log
// publication; it does not simulate execution or decide the verdict.
//
//testdouble:unit-substitute
type initTransition struct {
	states                 []*container.State
	texts                  []string
	inspections, logReads  int
	inspectError, logError error
	inspectAction          func()
}

func (c *initTransition) Inspect(context.Context) (*container.InspectResponse, error) {
	index := min(c.inspections, len(c.states)-1)
	c.inspections++
	if c.inspectAction != nil {
		c.inspectAction()
	}
	if c.inspectError != nil {
		return nil, c.inspectError
	}
	return &container.InspectResponse{State: c.states[index]}, nil
}

func (c *initTransition) Logs(context.Context) (io.ReadCloser, error) {
	index := min(c.logReads, len(c.texts)-1)
	c.logReads++
	if c.logError != nil {
		return nil, c.logError
	}
	return io.NopCloser(strings.NewReader(c.texts[index])), nil
}

func TestContainerFailureObservesInitTransitionAndLateLogs(t *testing.T) {
	fatal := "[FATAL tini (7)] exec sleep failed: No such file or directory"
	for _, test := range []struct {
		name   string
		states []*container.State
		texts  []string
	}{
		{"running-to-exited", []*container.State{{Status: container.StateRunning, Running: true}, {Status: container.StateExited, ExitCode: 127}}, []string{fatal}},
		{"created-to-exited-with-late-logs", []*container.State{{Status: container.StateCreated}, {Status: container.StateRunning, Running: true}, {Status: container.StateExited, ExitCode: 127}}, []string{"", fatal}},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &initTransition{states: test.states, texts: test.texts}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if !ContainerFailure(ctx, source) {
				t.Fatalf("missed explicit init failure after %d inspections and %d log reads", source.inspections, source.logReads)
			}
			if source.inspections < len(test.states) || source.logReads < len(test.texts) {
				t.Fatalf("accepted before complete stopped127/log evidence: %+v", source)
			}
		})
	}
}

func TestContainerFailureKeepsObservationFailuresInconclusive(t *testing.T) {
	fatal := "[FATAL tini (7)] exec sleep failed: No such file or directory"
	for _, test := range []struct {
		name                   string
		state                  *container.State
		text                   string
		inspectError, logError error
	}{
		{name: "permanently-running", state: &container.State{Status: container.StateRunning, Running: true}, text: fatal},
		{name: "permanently-created", state: &container.State{Status: container.StateCreated}, text: fatal},
		{name: "successful-stopped-exit", state: &container.State{Status: container.StateExited}, text: fatal},
		{name: "unrelated-stopped-exit", state: &container.State{Status: container.StateExited, ExitCode: 1}, text: fatal},
		{name: "killed", state: &container.State{Status: container.StateExited, ExitCode: 137}, text: fatal},
		{name: "logs-never-arrive", state: &container.State{ExitCode: 127}},
		{name: "arbitrary-logs", state: &container.State{ExitCode: 127}, text: "exec sleep failed: No such file or directory"},
		{name: "split-log-fragments", state: &container.State{ExitCode: 127}, text: "[FATAL tini (7)]\n)] exec sleep failed: No such file or directory"},
		{name: "runtime-state-error", state: &container.State{ExitCode: 127, Error: "runtime rejected container"}, text: fatal},
		{name: "permission-denial", state: &container.State{ExitCode: 127}, text: "[FATAL tini (7)] exec sleep failed: Permission denied"},
		{name: "inspect-transport-error", state: &container.State{ExitCode: 127}, text: fatal, inspectError: errors.New("inspect transport failure")},
		{name: "log-transport-error", state: &container.State{ExitCode: 127}, text: fatal, logError: errors.New("log transport failure")},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				source := &initTransition{states: []*container.State{test.state}, texts: []string{test.text}, inspectError: test.inspectError, logError: test.logError}
				// This is shorter than one retry interval: persistent negatives
				// must respect the caller's budget without spinning.
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
				defer cancel()
				if ContainerFailure(ctx, source) {
					t.Fatal("inconclusive state became missing-entrypoint evidence")
				}
				if source.inspections != 1 || source.logReads > 1 {
					t.Fatalf("expected one observation: %+v", source)
				}
			})
		})
	}
}

func TestContainerFailureHonorsCancellationBeforeAndDuringObservation(t *testing.T) {
	for _, before := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		source := &initTransition{states: []*container.State{{Status: container.StateRunning, Running: true}}, texts: []string{""}}
		if before {
			cancel()
		} else {
			source.inspectAction = cancel
		}
		if ContainerFailure(ctx, source) {
			t.Fatal("canceled observation became missing-entrypoint evidence")
		}
		if before && source.inspections != 0 {
			t.Fatal("canceled request inspected the container")
		}
		if source.inspections > 1 || source.logReads != 0 {
			t.Fatalf("canceled request continued Docker observation: %+v", source)
		}
		cancel()
	}
}
