package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
)

// Limits of a NativeCommand.
const (
	MaxNativeCommandTimeout = time.Hour
	MaxNativeCommandOutput  = 64 << 20
	MaxNativeCommandInput   = 64 << 20
	// NativeCommandStopTimeout bounds one attempt to stop a command inside its
	// container: the canceler and, when it fails, one inspection of the
	// container. The attempt has this budget of its own, independent of the
	// caller's context, which has usually ended.
	NativeCommandStopTimeout = supervised.CancelTimeout + nativeInspectTimeout
	nativeInspectTimeout     = 5 * time.Second
	// Native timeouts need room for exec startup and the supervisor's final
	// report. Core CLI reads retain their independent short retry allowance.
	nativeExecCushion = 2 * time.Second
)

// ErrNativeCommandIncomplete marks a NativeCommandResult that timed out or
// whose output was truncated: its bytes are not the command's complete output.
var ErrNativeCommandIncomplete = errors.New("native command did not complete within its limits")

// errNativeTerminated is the cause with which Terminate cancels a running
// command. It has the same text as errClusterTerminated on purpose: this one is
// only a context cause, and errClusterTerminated is the error that callers
// see, which has a category.
var errNativeTerminated = errors.New("ceph cluster is terminated")

var errNativeTargetRemoved = errors.New("native command target is being removed")

// errClusterTerminated refuses a request to a terminated cluster.
var errClusterTerminated error = &categoryError{text: "ceph cluster is terminated", kind: ErrInvalidRequest}

// NativeCommand is one native command that RunNativeCommand runs under a
// supervisor inside a container.
type NativeCommand struct {
	// Argv is the program and its arguments. It runs without a shell.
	Argv []string
	// Timeout bounds the command's run time, at most
	// MaxNativeCommandTimeout. The caller's context can shorten it.
	Timeout time.Duration
	// MaxStdout and MaxStderr bound each output stream inside the container,
	// each at most MaxNativeCommandOutput bytes.
	MaxStdout, MaxStderr int
	// Label names the command in errors, which never contain its arguments
	// or output. It defaults to "native command".
	Label string
	// Input, when set, is the command's standard input, and MaxInput, at
	// most MaxNativeCommandInput, bounds the bytes written to it in all.
	// Without Input the command's standard input is empty, and MaxInput must
	// be 0. An Input serves one command.
	Input    *NativeInput
	MaxInput int
}

// NativeCommandResult is the outcome of a supervised native command. Stdout
// and Stderr are separate, raw and binary-safe.
type NativeCommandResult struct {
	Stdout, Stderr []byte
	// ExitCode is the command's exit code; a nonzero one is not an error.
	ExitCode int
	// TimedOut means that the supervisor killed the command's process group
	// at its deadline; the output is what it wrote until then.
	TimedOut bool
	// StdoutTruncated and StderrTruncated mean that a stream exceeded its
	// limit; the result holds its first bytes.
	StdoutTruncated, StderrTruncated bool
	// InputWritten counts the bytes of Input that the input stream to the
	// container took, and InputDelivered those that the supervisor wrote into
	// the command's standard input; the command may not have read all of
	// them. They differ when the command ended, or closed its standard input,
	// before it took everything. InputEOF means that the command's standard
	// input ended after all InputWritten bytes, because Input was closed.
	InputWritten, InputDelivered int64
	InputEOF                     bool
}

// Complete reports whether the command finished within its time and output
// limits, so that its output is complete.
//
//purpose:native
func (r NativeCommandResult) Complete() bool {
	return !r.TimedOut && !r.StdoutTruncated && !r.StderrTruncated
}

// NativeCommandUnstoppedError reports a native command that RunNativeCommand,
// a daemon AdminSocket, or a supervised command of a service or cross-cluster
// fixture, such as rgw.Gateway.Admin, could not confirm as stopped after its
// call ended early: it may still run in its container. Stop retries the confirmation;
// Terminate also tries it.
type NativeCommandUnstoppedError struct {
	invocation *nativeInvocation
	err        error
}

func (e *NativeCommandUnstoppedError) Error() string {
	if e.invocation == nil {
		return "native command may still run in its container"
	}
	return fmt.Sprintf("%s may still run in its container: %v", e.invocation.label, e.err)
}

func (e *NativeCommandUnstoppedError) Unwrap() error { return e.err }

// Stop stops the command, or confirms that it ended with its container, and
// returns nil once the command can no longer run: after the container was
// removed, or once it runs again after a restart. A stopped container cannot
// confirm anything until then. Each attempt has its own
// NativeCommandStopTimeout, and waits for a concurrent attempt within ctx.
// Stop is idempotent and can be retried, also after Terminate.
//
//purpose:native,lifetime
func (e *NativeCommandUnstoppedError) Stop(ctx context.Context) error {
	inv := e.invocation
	if inv == nil {
		return errors.New("native command error has no invocation")
	}
	if err := inv.stop(ctx); err != nil {
		return err
	}
	if inv.owner != nil {
		inv.owner.native.calls.forget(inv)
	}
	return nil
}

// validateNativeCommand checks a command before anything runs and returns
// its label.
func validateNativeCommand(command NativeCommand) (string, error) {
	label := command.Label
	if label == "" {
		label = "native command"
	}
	switch {
	case len(label) > 128 || strings.IndexFunc(label, unicode.IsControl) >= 0:
		return "", errors.New("native command label must be at most 128 bytes without control characters")
	case len(command.Argv) == 0 || command.Argv[0] == "":
		return "", fmt.Errorf("%s needs a program", label)
	case slices.ContainsFunc(command.Argv, func(arg string) bool { return strings.IndexByte(arg, 0) >= 0 }):
		return "", fmt.Errorf("%s arguments must not contain NUL", label)
	case command.Timeout <= 0 || command.Timeout > MaxNativeCommandTimeout:
		return "", fmt.Errorf("%s timeout must be positive and at most %v", label, MaxNativeCommandTimeout)
	case command.MaxStdout <= 0 || command.MaxStdout > MaxNativeCommandOutput || command.MaxStderr <= 0 || command.MaxStderr > MaxNativeCommandOutput:
		return "", fmt.Errorf("%s output limits must be positive and at most %d bytes", label, MaxNativeCommandOutput)
	case command.Input == nil && command.MaxInput != 0:
		return "", fmt.Errorf("%s input limit needs an Input", label)
	case command.Input != nil && (command.MaxInput <= 0 || command.MaxInput > MaxNativeCommandInput):
		return "", fmt.Errorf("%s input limit must be positive and at most %d bytes", label, MaxNativeCommandInput)
	case command.Input != nil && (command.Input.writes == nil || command.Input.claimed.Load()):
		return "", fmt.Errorf("%s input must come from NewNativeInput and serve no other command", label)
	}
	return label, nil
}

// RunNativeCommand runs one native command in target under the supervisor
// that the module's own native queries use. target is the control container,
// a daemon or service container of this cluster, or a container of the caller
// attached to the cluster's network (the host network for a host-network
// cluster); the call never adopts, stops or removes the caller's container.
// target must be running, not paused, and have python3, which runs the
// supervisor. A malformed command or an ended ctx fails before anything runs.
//
// The supervisor starts the command in its own process group, bounds each
// output stream inside the container and kills the group at the deadline,
// Timeout shortened to ctx's deadline. A command that times out or exceeds an
// output limit returns its result, marked by TimedOut or the Truncated flags,
// with an error that wraps ErrNativeCommandIncomplete. A descendant that
// starts its own session leaves the group and is not stopped.
//
// When ctx ends first, the call stops the command inside the container before
// it returns, also when Docker had not started it yet, within its own
// NativeCommandStopTimeout. When that cannot be confirmed, for example because
// the container is paused or a signal killed the supervisor, the error is a
// *NativeCommandUnstoppedError, whose Stop retries. Terminate cancels running
// commands and stops those not confirmed. Stopping a command does not undo
// what it already did, such as a MON command it had sent, and nothing is
// retried. Errors name the command by Label; a failure of Docker or of
// target's implementation appears only by its kind, and errors.Unwrap returns
// the original error, whose text may quote anything. diagnostics.Redact redacts
// output that a test logs.
//
// With Input, the supervisor runs in an exec of the Docker engine with its
// standard input attached, and passes what Input writes to the command; see
// NativeInput. The call stops taking writes when the command ends, and
// returns only after its input and output work ended. Its deadline and
// cancellation stop the command as without Input, and a write in progress
// then fails. If the attached output closes first, inspecting the supervisor's
// exit has a separate budget of up to 10 seconds before any stop attempt.
// That inspection can continue after ctx ends. A malformed limit or an Input
// that served another command fails before anything runs or any input is taken.
//
// Failures before the command runs are classified: a malformed command, or a
// target that the cluster neither owns nor has attached, or that is stopped or
// paused, is ErrInvalidRequest; a target without python3, or a program that
// does not exist or is not executable, is ErrImageCapability; a program that
// could not start for want of a process or memory, or that a security policy
// refused, and other Docker failures are ErrEnvironmentUnavailable. A container
// that disappears or stops after the command was sent matches no category,
// since the command may have run, and neither do context errors,
// ErrNativeCommandIncomplete, ErrNativeInputClosed or
// *NativeCommandUnstoppedError. The project's essential, client, cephfs,
// rbd-aux and rgw role images provide python3; every call still checks its
// target, whatever the image.
//
//purpose:native
func (c *Container) RunNativeCommand(ctx context.Context, target testcontainers.Container, command NativeCommand) (NativeCommandResult, error) {
	label, err := validateNativeCommand(command)
	if err != nil {
		return NativeCommandResult{}, classify(ErrInvalidRequest, err)
	}
	if err := ctx.Err(); err != nil {
		return NativeCommandResult{}, err
	}
	if target == nil || target.GetContainerID() == "" {
		return NativeCommandResult{}, invalidRequest("%s needs a started container", label)
	}
	// A Docker call that ctx ended may fail without wrapping ctx's error.
	if err := c.admitNativeTarget(ctx, target); err != nil {
		if ctx.Err() != nil {
			return NativeCommandResult{}, safeNativeError(fmt.Errorf("%s: %w", label, errors.Join(err, ctx.Err())))
		}
		return NativeCommandResult{}, safeNativeError(fmt.Errorf("%s: %w", label, classifyNativeBackend(err, false)))
	}
	state, err := target.State(ctx)
	if err != nil {
		err = &supervised.BackendError{Op: "inspect the container", Err: err}
	}
	switch {
	case ctx.Err() != nil:
		return NativeCommandResult{}, safeNativeError(fmt.Errorf("%s: %w", label, errors.Join(err, ctx.Err())))
	case err != nil && !errdefs.IsNotFound(err) && !errdefs.IsConflict(err):
		return NativeCommandResult{}, safeNativeError(fmt.Errorf("%s: %w", label, classifyNativeBackend(err, false)))
	case err != nil || state == nil || !state.Running || state.Paused:
		return NativeCommandResult{}, safeNativeError(classify(ErrInvalidRequest, errors.Join(fmt.Errorf("%s needs a running, unpaused container", label), err)))
	}
	var claim func() bool
	if command.Input != nil {
		claim = func() bool { return command.Input.claimed.CompareAndSwap(false, true) }
	}
	report, err := c.invokeNative(ctx, target, target.GetContainerID(), label, claim, func(runCtx context.Context) (supervised.Report, error) {
		return runSupervisedNativeCommand(runCtx, target, label, command)
	})
	if err != nil {
		return NativeCommandResult{}, err
	}
	return nativeCommandResult(label, report)
}

// invokeNative owns admission through settlement. Role commands have no
// fenceable instance, and an unowned role has no termination registry.
func (c *Container) invokeNative(ctx context.Context, target testcontainers.Container, instance, label string, claim func() bool, run func(context.Context) (supervised.Report, error)) (supervised.Report, error) {
	// An unowned role has no termination registry. Keep the caller's
	// context lifetime across commands in a single observation.
	runCtx, cancel := ctx, context.CancelCauseFunc(func(error) {})
	if c != nil {
		runCtx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
	}
	inv := newNativeInvocation(c, target, instance, label, cancel)
	if c != nil {
		switch c.native.calls.admit(inv, claim) {
		case nativeRefusedClosed:
			return supervised.Report{}, fmt.Errorf("%s: %w", label, errClusterTerminated)
		case nativeRefusedFenced:
			return supervised.Report{}, invalidRequest("%s target is fenced for its removal or replacement", label)
		case nativeRefusedClaim:
			return supervised.Report{}, invalidRequest("%s input serves another command", label)
		}
	}
	report, err := run(runCtx)
	unstopped, _ := supervised.Unconfirmed(err)
	var notStopped *supervised.NotStoppedError
	if unstopped != "" && !errors.As(err, &notStopped) {
		// A signal killed the supervisor before its cleanup, and nothing has
		// tried to stop its command yet.
		inv.marker = unstopped
		if stopErr := inv.stop(context.WithoutCancel(ctx)); stopErr != nil {
			err = errors.Join(err, stopErr)
		} else {
			unstopped = ""
		}
	}
	if c != nil {
		c.finishInvocation(inv, unstopped, unstopped != "")
	} else {
		inv.marker = unstopped
		close(inv.done)
	}
	if cause := context.Cause(runCtx); err != nil && ctx.Err() == nil &&
		(errors.Is(cause, errNativeTerminated) || errors.Is(cause, errNativeTargetRemoved)) {
		err = fmt.Errorf("%s: %w: %w", label, cause, err)
	}
	err = safeNativeError(err)
	if unstopped != "" {
		return supervised.Report{}, &NativeCommandUnstoppedError{invocation: inv, err: err}
	}
	if launchErr := nativeLaunchError(label, "the container", err); launchErr != nil {
		return supervised.Report{}, launchErr
	}
	switch {
	case err != nil && ctx.Err() == nil && !errors.Is(err, errNativeTerminated) && !errors.Is(err, errNativeTargetRemoved):
		// The command may have run: its outcome is unknown.
		return supervised.Report{}, classifyNativeBackend(err, true)
	case err != nil:
		return supervised.Report{}, err
	}
	return report, nil
}

// runSupervisedNativeCommand runs a validated command in target under the
// supervisor, with its Input attached when it has one. Admission, invocation
// tracking and stopping an unconfirmed command stay with the caller.
func runSupervisedNativeCommand(ctx context.Context, target testcontainers.Container, label string, command NativeCommand) (supervised.Report, error) {
	if in := command.Input; in != nil {
		return supervised.RunInputWithExecCushion(ctx, target, label, command.Timeout, nativeExecCushion, command.MaxStdout, command.MaxStderr,
			supervised.Input{Limit: int64(command.MaxInput), Writes: in.writes, Closed: in.closed, Finished: in.finished}, command.Argv...)
	}
	return supervised.RunWithExecCushion(ctx, target, label, command.Timeout, nativeExecCushion, command.MaxStdout, command.MaxStderr, command.Argv...)
}

// nativeCommandResult returns the result of a supervisor report. A command
// that timed out or exceeded an output limit returns its result with an error
// that wraps ErrNativeCommandIncomplete; a nonzero exit is a result.
func nativeCommandResult(label string, report supervised.Report) (NativeCommandResult, error) {
	result := NativeCommandResult{Stdout: report.Stdout, Stderr: report.Stderr, ExitCode: report.ExitCode,
		TimedOut: report.TimedOut, StdoutTruncated: report.StdoutTruncated, StderrTruncated: report.StderrTruncated,
		InputWritten: report.InputWritten, InputDelivered: report.InputDelivered, InputEOF: report.InputEOF}
	if !result.Complete() {
		return result, fmt.Errorf("%s: %w (timed out %t, stdout truncated %t, stderr truncated %t)", label, ErrNativeCommandIncomplete,
			result.TimedOut, result.StdoutTruncated, result.StderrTruncated)
	}
	return result, nil
}

// admitNativeTarget accepts a container of this cluster, or one of the caller
// attached to the cluster's network.
func (c *Container) admitNativeTarget(ctx context.Context, target testcontainers.Container) error {
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	owned, err := c.monitorTopology().ownsNativeTarget(ctx, target.GetContainerID())
	if err != nil {
		c.mu.Unlock()
		return err
	}
	networks := c.nets.bridgeNames()
	hostNetwork := c.settings.hostNetwork
	c.mu.Unlock()
	if !owned {
		var err error
		if owned, err = c.controlPlane.owns(ctx, target.GetContainerID()); err != nil {
			return err
		}
	}
	if owned {
		return nil
	}
	attached, err := target.Networks(ctx)
	if err != nil {
		return &supervised.BackendError{Op: "inspect the container's networks", Err: err}
	}
	if hostNetwork && slices.Contains(attached, "host") {
		return nil
	}
	for _, name := range networks {
		if slices.Contains(attached, name) {
			return nil
		}
	}
	return invalidRequest("the container is neither part of this cluster nor attached to its network")
}
