package fault

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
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
	inspect func(context.Context) (mobycl.ContainerInspectResult, error)
	cancel  func(context.Context, testcontainers.Container, string, string) error
	// start starts a helper from image, the admitted target's image.
	start      func(ctx context.Context, image string) (testcontainers.Container, error)
	image      string
	helper     testcontainers.Container
	generation cpuGeneration
	sent       bool
	complete   bool
	// pending is the marker of a command that is not known to have ended.
	pending string
	// spent marks a helper that must be removed before anything else runs: a
	// command in it can no longer be cancelled, or its start failed.
	spent bool
}

// begin starts the first helper from the admitted target's image. A helper
// returned with an error is owned.
func (h *cgroupHelper) begin(ctx context.Context, image string) error {
	h.image = image
	var err error
	h.helper, err = h.start(ctx, image)
	return err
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
// have ended; nothing else runs in the helper until Restore settles it. A
// supervisor that died, or could not clean up, no longer answers a
// cancellation, so only the end of its container ends the command.
func (h *cgroupHelper) track(err error) {
	marker, unconfirmed := supervised.Unconfirmed(err)
	if !unconfirmed {
		return
	}
	h.pending = marker
	var running *supervised.NotStoppedError
	h.spent = !errors.As(err, &running)
}

// settled refuses an observation while a command is unsettled.
func (h *cgroupHelper) settled() error {
	if h.pending != "" || h.spent || h.helper == nil {
		return nshelper.InvalidRequest("restore the unsettled %s operation before reading status", h.name)
	}
	return nil
}

// settle ends an unsettled command: it cancels the command or, when that
// does not confirm its end, removes the helper, whose processes end with its
// container. It leaves no helper then.
func (h *cgroupHelper) settle(ctx context.Context) error {
	var cancelErr error
	if h.pending != "" && !h.spent {
		if cancelErr = h.cancel(ctx, h.helper, h.name+" controller", h.pending); cancelErr == nil {
			h.pending = ""
			return nil
		}
		if ctx.Err() != nil {
			return cancelErr
		}
		h.spent = true
	}
	if !h.spent {
		return nil
	}
	if err := h.remove(ctx); err != nil {
		return errors.Join(cancelErr, err)
	}
	h.pending, h.spent = "", false
	return nil
}

// remove removes the helper, if there is one.
func (h *cgroupHelper) remove(ctx context.Context) error {
	return servicehook.ClassifyExec(ctx, h.terminate(ctx))
}

func (h *cgroupHelper) terminate(ctx context.Context) error {
	if h.helper == nil {
		return nil
	}
	if err := h.helper.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil && !errdefs.IsNotFound(err) {
		return err
	}
	h.helper = nil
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

// abandonTimeout bounds the removal of the helper of a refused limit.
const abandonTimeout = 30 * time.Second

// abandon ends a limit that failed with cause before its change was sent. It
// removes the helper, also after ctx ended, and reports whether nothing is
// owned any more. A command that may still run, or a helper that cannot be
// removed, stays owned.
func (h *cgroupHelper) abandon(ctx context.Context, cause error) (bool, error) {
	if h.sent || h.pending != "" || h.spent {
		return false, cause
	}
	removal, cancel := context.WithTimeout(context.WithoutCancel(ctx), abandonTimeout)
	defer cancel()
	if err := h.terminate(removal); err != nil {
		return false, errors.Join(cause, fmt.Errorf("remove the %s limit helper: %w", h.name, servicehook.ClassifyExec(ctx, err)))
	}
	return true, cause
}

func (h *cgroupHelper) isComplete(ctx context.Context) (bool, error) {
	if err := lockMutex(ctx, &h.mu); err != nil {
		return false, err
	}
	defer h.mu.Unlock()
	return h.complete, nil
}

// release settles the lease in order: it ends an unsettled command, restores a
// sent change with restore while the admitted generation still runs, and
// removes the helper. When the unsettled command ended with its helper,
// restore runs in a new one. A stopped or removed target has no runtime value
// to restore; a restarted one is refused. Each confirmed step is kept, so a
// retry resumes after it, and a completed lease releases nothing.
func (h *cgroupHelper) release(ctx context.Context, restore func(context.Context) error) error {
	if err := lockMutex(ctx, &h.mu); err != nil {
		return err
	}
	defer h.mu.Unlock()
	if h.complete {
		return nil
	}
	if err := h.settle(ctx); err != nil {
		return err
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
				if h.helper == nil {
					if h.helper, err = h.start(ctx, h.image); err != nil {
						h.spent = h.helper != nil
						return err
					}
				}
				if err := restore(ctx); err != nil {
					return err
				}
			}
		}
		h.sent = false
	}
	if err := h.remove(ctx); err != nil {
		return err
	}
	h.complete = true
	return nil
}
