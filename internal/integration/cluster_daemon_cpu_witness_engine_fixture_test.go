package integration_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
)

// Docker-free fixtures for the engine adapter of the CPU witness. Synthetic
// inspection responses only. Not covered: no engine call, no native cgroup and
// no claim about the installed engine or kernel.

func goodInspect() container.InspectResponse {
	return container.InspectResponse{
		ID:    "c1",
		State: &container.State{Running: true, Pid: 4242, StartedAt: "2026-10-25T00:00:00.000000001Z"},
	}
}

func TestCPUEngineStateCopiesTheFenceFields(t *testing.T) {
	in := goodInspect()
	in.RestartCount = 2
	in.State.Paused, in.State.Restarting = true, true
	s, err := cpuEngineStateFromInspect(in)
	want := cpuEngineState{ID: "c1", StartedAt: in.State.StartedAt, PID: 4242, Running: true, Paused: true, Restarting: true, RestartCount: 2}
	if err != nil || s != want {
		t.Fatalf("got %+v %v, want %+v", s, err, want)
	}
	if err := s.Check(containerGeneration{ID: "c1", StartedAt: in.State.StartedAt}, 4242); !errors.Is(err, errCPUBinding) {
		t.Fatalf("paused restarted state must be refused by the fence: %v", err)
	}
}

func TestCPUEngineStateRefusesMissingFieldsInsteadOfDecodingEmpty(t *testing.T) {
	for name, c := range map[string]struct {
		mutate func(*container.InspectResponse)
		reason string
	}{
		"nil state":        {func(c *container.InspectResponse) { c.State = nil }, "inspection has no state"},
		"empty id":         {func(c *container.InspectResponse) { c.ID = "" }, "inspection lacks identity"},
		"empty start time": {func(c *container.InspectResponse) { c.State.StartedAt = "" }, "inspection lacks identity"},
		// Two empty states would compare equal, so a fence could not tell them apart.
		"empty inspection": {func(c *container.InspectResponse) { *c = container.InspectResponse{} }, "inspection has no state"},
	} {
		in := goodInspect()
		c.mutate(&in)
		if _, err := cpuEngineStateFromInspect(in); !errors.Is(err, errCPUEngineState) || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%s: got %v, want %q", name, err, c.reason)
		}
	}
}
