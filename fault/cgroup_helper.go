package fault

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// cgroupHelper is the ownership protocol that the I/O and memory limit
// leases share: the admitted Docker generation of the target, the
// privileged helper that writes its cgroup, a supervised command whose
// outcome is not settled, whether a change was sent, and completion. The
// controller keeps its typed requests, the keys it selected and restores,
// and its observation.
type cgroupHelper struct {
	mu sync.Mutex
	// name names the controller in errors ("memory", "I/O") and limit the
	// requested fault ("a memory limit").
	name, limit string
	// inspect reads the target that the lease admitted.
	inspect    func(context.Context) (mobycl.ContainerInspectResult, error)
	cancel     func(context.Context, testcontainers.Container, string, string) error
	helper     testcontainers.Container
	generation cpuGeneration
	sent       bool
	complete   bool
	pending    *supervised.NotStoppedError
}

// running returns the generation of a running, unpaused target.
func (h *cgroupHelper) running(result mobycl.ContainerInspectResult) (cpuGeneration, error) {
	c := result.Container
	if c.State == nil || c.Config == nil || c.State.StartedAt == "" {
		return cpuGeneration{}, fmt.Errorf("incomplete %s target inspection", h.name)
	}
	if !c.State.Running || c.State.Paused || c.State.Restarting {
		return cpuGeneration{}, nshelper.InvalidRequest("%s needs the same running, unpaused target", h.limit)
	}
	return cpuGeneration{StartedAt: c.State.StartedAt, PID: c.State.Pid, RestartCount: c.RestartCount}, nil
}

// admit records the generation of the running target and returns its
// inspection. Nothing is owned yet when it fails.
func (h *cgroupHelper) admit(ctx context.Context) (mobycl.ContainerInspectResult, error) {
	result, err := h.inspect(ctx)
	if err != nil {
		return result, err
	}
	h.generation, err = h.running(result)
	return result, err
}

// check refuses a target that no longer runs the admitted generation.
func (h *cgroupHelper) check(ctx context.Context) error {
	result, err := h.inspect(ctx)
	if err != nil {
		return err
	}
	generation, err := h.running(result)
	if err != nil {
		return err
	}
	if generation != h.generation {
		return nshelper.InvalidRequest("the %s limited target was restarted or replaced", h.name)
	}
	return nil
}

// sameRun refuses an inspection of a target that restarted since admission,
// running or not.
func (h *cgroupHelper) sameRun(result mobycl.ContainerInspectResult) error {
	state := result.Container.State
	if state == nil {
		return fmt.Errorf("%s target inspection has no state", h.name)
	}
	if state.Restarting || state.StartedAt != h.generation.StartedAt || result.Container.RestartCount != h.generation.RestartCount {
		return nshelper.InvalidRequest("the %s limited target was restarted", h.name)
	}
	return nil
}

// track retains a helper command whose supervised process is not known to
// have stopped; nothing else runs in the helper until Restore settles it.
func (h *cgroupHelper) track(err error) {
	var pending *supervised.NotStoppedError
	if errors.As(err, &pending) {
		h.pending = pending
	}
}

// settled refuses an observation while a command is unsettled.
func (h *cgroupHelper) settled() error {
	if h.pending != nil {
		return nshelper.InvalidRequest("restore the unsettled %s operation before reading status", h.name)
	}
	return nil
}

// send fences the admitted generation and then sends the change. From then
// on the lease owns the selected values, whatever write reports.
func (h *cgroupHelper) send(ctx context.Context, write func(context.Context) error) error {
	if err := h.check(ctx); err != nil {
		return err
	}
	h.sent = true
	return write(ctx)
}

func (h *cgroupHelper) isComplete(ctx context.Context) (bool, error) {
	if err := lockMutex(ctx, &h.mu); err != nil {
		return false, err
	}
	defer h.mu.Unlock()
	return h.complete, nil
}

// release settles the lease in order: it cancels an unsettled command,
// restores a sent change with restore while the admitted generation still
// runs, and removes the helper. A missing helper counts as cancelled: the
// command ended with its container. A stopped or removed target has no
// runtime value to restore; a restarted one is refused. Each confirmed step
// is kept, so a retry resumes after it, and a completed lease releases
// nothing.
func (h *cgroupHelper) release(ctx context.Context, restore func(context.Context) error) error {
	if err := lockMutex(ctx, &h.mu); err != nil {
		return err
	}
	defer h.mu.Unlock()
	if h.complete {
		return nil
	}
	if h.pending != nil {
		if err := h.cancel(ctx, h.helper, h.name+" controller", h.pending.Marker); err != nil && !errdefs.IsNotFound(err) {
			return err
		}
		h.pending = nil
	}
	if h.sent {
		result, err := h.inspect(ctx)
		if err != nil && !errdefs.IsNotFound(err) {
			return err
		}
		if err == nil {
			if err := h.sameRun(result); err != nil {
				return err
			}
			if result.Container.State.Running {
				if err := h.check(ctx); err != nil {
					return err
				}
				if err := restore(ctx); err != nil {
					return err
				}
			}
		}
		h.sent = false
	}
	if h.helper != nil {
		if err := h.helper.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil && !errdefs.IsNotFound(err) {
			return err
		}
	}
	h.complete = true
	return nil
}
