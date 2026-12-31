package integration_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

type memoryAllocation struct {
	exit     int
	complete bool
	err      error
}

func (a memoryAllocation) check() error {
	if a.err != nil || !a.complete || a.exit != 0 {
		return fmt.Errorf("allocator failed: exit=%d complete=%t error=%v", a.exit, a.complete, a.err)
	}
	return nil
}

type memoryPressureObservation struct {
	status     fault.MemoryLimitStatus
	allocation *memoryAllocation
}

// waitMemoryPressure reads local counters even when completion or the observation
// deadline wins the select. A successful allocation alone never proves pressure.
// read uses its own bounded context so the final read can outlive this window.
func waitMemoryPressure(ctx context.Context, before *fault.MemoryLimitReading, done <-chan memoryAllocation, tick <-chan time.Time, read func() (fault.MemoryLimitStatus, error)) (memoryPressureObservation, error) {
	var observation memoryPressureObservation
	for {
		var terminal error
		select {
		case result := <-done:
			observation.allocation = &result
			terminal = fmt.Errorf("allocation completed without a local high event")
		case <-ctx.Done():
			terminal = fmt.Errorf("no local high event: %w", ctx.Err())
		case <-tick:
		}
		var err error
		observation.status, err = read()
		if err != nil {
			return observation, fmt.Errorf("pressure status: %w", err)
		}
		after := observation.status.Kernel
		if before == nil || after == nil {
			return observation, fmt.Errorf("missing live memory pressure reading")
		}
		if after.High != before.High || after.Max != before.Max || after.SwapMax != before.SwapMax {
			return observation, fmt.Errorf("memory limits changed during pressure observation")
		}
		if observation.allocation != nil {
			if err := observation.allocation.check(); err != nil {
				return observation, err
			}
		}
		if after.Events["high"] > before.Events["high"] {
			return observation, nil
		}
		if terminal != nil {
			return observation, terminal
		}
	}
}

// memoryOOMKill returns nil once outcome shows that the kernel killed the
// daemon at the hard limit. Docker sets OOMKilled from an event that is lost
// when the container's cgroup is removed before the event is read, so an
// oom_kill count above before, the last reading of the same run, counts too.
func memoryOOMKill(before *fault.MemoryLimitReading, outcome fault.MemoryLimitStatus) error {
	if outcome.Running || outcome.Kernel != nil || outcome.ExitCode != 137 {
		return fmt.Errorf("the daemon was not killed: running %t, exit %d", outcome.Running, outcome.ExitCode)
	}
	if outcome.OOMKilled {
		return nil
	}
	if before == nil || outcome.LastKernel == nil || outcome.LastKernel.Events["oom_kill"] <= before.Events["oom_kill"] {
		return fmt.Errorf("neither Docker nor the kernel counters report an OOM kill")
	}
	return nil
}
