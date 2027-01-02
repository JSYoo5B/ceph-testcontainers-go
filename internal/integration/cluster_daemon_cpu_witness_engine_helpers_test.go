package integration_test

import (
	"errors"
	"fmt"

	"github.com/moby/moby/api/types/container"
)

// This file is the engine adapter for the cgroup witness binder. It converts
// one engine inspection into the cpuEngineState the fence compares. The
// conversion is pure, so the Docker-free fixtures drive it with
// synthetic inspection responses. Nothing here mutates a container.

var errCPUEngineState = errors.New("cpu engine state is not usable")

// cpuEngineStateFromInspect copies the fence fields out of an inspection. A
// missing state block, ID or start time is a refusal: it must not decode into
// an empty state that could later compare equal to another empty state.
func cpuEngineStateFromInspect(c container.InspectResponse) (cpuEngineState, error) {
	if c.State == nil {
		return cpuEngineState{}, fmt.Errorf("%w: inspection has no state", errCPUEngineState)
	}
	if c.ID == "" || c.State.StartedAt == "" {
		return cpuEngineState{}, fmt.Errorf("%w: inspection lacks identity", errCPUEngineState)
	}
	return cpuEngineState{
		ID:           c.ID,
		StartedAt:    c.State.StartedAt,
		PID:          c.State.Pid,
		Running:      c.State.Running,
		Paused:       c.State.Paused,
		Restarting:   c.State.Restarting,
		RestartCount: c.RestartCount,
	}, nil
}
