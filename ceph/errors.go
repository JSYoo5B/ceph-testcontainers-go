package ceph

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
)

// Error categories. A classified error matches one of them with errors.Is,
// and errors.As with *OperationError or *NativeFailure returns its details.
// An error joined from several failures, such as a failed change and a failed
// restoration, can match several. Context errors, ErrNativeCommandIncomplete
// and *NativeCommandUnstoppedError keep their own contracts and belong to no
// category: a call that ctx ended is never classified by what it could not
// finish. An error that matches no category is a failed check of the
// fixture's own, such as output it could not parse, or a failure whose
// outcome is unknown, such as a container that disappeared after a native
// command was sent to it.
var (
	// ErrInvalidRequest identifies a classified argument or state refusal,
	// such as a terminated cluster or a container outside its ownership and
	// attachments. A refusal can follow native reads or partial setup. Consult
	// the operation's contract for preflight checks and partial handles.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrUnsupported reports a native feature that the Ceph of the relevant
	// target lacks, established before any change from that target's own
	// capability, such as an option that its tool does not list, or from a
	// documented limit of the release it runs. AddressDualStack establishes
	// it after startup instead, from the addresses that the daemons
	// advertise. *OperationError names the feature, the target and its
	// version.
	ErrUnsupported = errors.New("unsupported by the target's Ceph")
	// ErrNotImplemented reports an operation or compatibility path the
	// fixture deliberately leaves unimplemented. OperationError.Capability
	// names the missing fixture behavior. The target's Ceph may support it.
	// A native ENOSYS remains an ErrNativeFailure.
	ErrNotImplemented = errors.New("not implemented by the fixture")
	// ErrImageCapability reports an image that lacks what the operation
	// needs: an executable or runtime, such as the python3 of the
	// supervisor, or an optional extension that was not selected or does not
	// meet its contract.
	ErrImageCapability = errors.New("image capability unavailable")
	// ErrEnvironmentUnavailable reports that the Docker engine, the host, the
	// kernel or the permissions of a container cannot provide what the
	// operation needs, although the image may be valid. When it comes from a
	// call that had sent a native command, the command may have run.
	ErrEnvironmentUnavailable = errors.New("runtime environment unavailable")
	// ErrNativeFailure reports a native command that ran and failed: Ceph
	// refused the request, a resource was missing, permission was denied or
	// I/O failed. *NativeFailure carries the native status.
	ErrNativeFailure = errors.New("native operation failed")
)

// OperationError is a classified failure with the details that identify it.
// Its text never includes command arguments, raw output or credentials.
type OperationError struct {
	// Kind is the category: ErrInvalidRequest, ErrUnsupported, ErrNotImplemented,
	// ErrImageCapability, ErrEnvironmentUnavailable, ErrNativeFailure.
	Kind error
	// Op names the operation, such as "create client", when the error's
	// text does not already start with it.
	Op string
	// Target names the container or cluster that the failure concerns, such
	// as "control", "osd.0", "destination cluster" or "netem helper".
	Target string
	// Version is the Ceph release observed on Target, when it matters.
	Version string
	// Image is the immutable ID of Target's image, when the fixture read it.
	Image string
	// Capability names the missing fixture path, native feature or tool, such as
	// "ceph-authtool --key-type" or "python3".
	Capability string
	// Err is the cause.
	Err error
}

func (e *OperationError) Error() string {
	var text strings.Builder
	if e.Op != "" {
		text.WriteString(e.Op)
	}
	switch {
	case e.Err != nil && e.Op != "":
		text.WriteString(": " + e.Err.Error())
	case e.Err != nil:
		text.WriteString(e.Err.Error())
	case e.Kind != nil && e.Op != "":
		text.WriteString(": " + e.Kind.Error())
	case e.Kind != nil:
		text.WriteString(e.Kind.Error())
	}
	details := []string{}
	if e.Target != "" {
		details = append(details, e.Target)
	}
	if e.Version != "" {
		details = append(details, "Ceph "+e.Version)
	}
	if e.Image != "" {
		details = append(details, "image "+e.Image)
	}
	if len(details) > 0 {
		text.WriteString(" (" + strings.Join(details, ", ") + ")")
	}
	return text.String()
}

// Is reports whether target is the error's category.
func (e *OperationError) Is(target error) bool { return e.Kind != nil && target == e.Kind }

func (e *OperationError) Unwrap() error { return e.Err }

// NativeFailure is the status of a native command that ran and exited
// nonzero. errors.Is matches it with ErrNativeFailure, and with
// fs.ErrNotExist, fs.ErrPermission or fs.ErrExist when the tool reported
// ENOENT, EACCES or EPERM, or EEXIST. RunNativeCommand returns a nonzero exit
// as its result instead; the module's own commands and Ceph return this.
type NativeFailure struct {
	// Program is the command's program, such as "ceph" or "rbd"; the rest of
	// its arguments is never recorded.
	Program string
	// ExitCode is its exit code.
	ExitCode int
	// Errno is the error code that the tool reported, such as "ENOENT", or
	// "" when it reported none. It is read from the "Error ENOENT:" that
	// starts a line of Ceph and from the last "(2) No such file or directory"
	// of a line of the other tools, never guessed from the exit code.
	Errno string
	// Reason is the tool's own explanation: the lines of its error output
	// without Ceph's log lines, joined with "; ", at most
	// MaxNativeFailureReason bytes, with keys and the secrets that
	// diagnostics.Redact recognizes replaced. It can name resources of the
	// request, such as a pool.
	Reason string
}

// MaxNativeFailureReason bounds NativeFailure.Reason.
const MaxNativeFailureReason = 512

func (f *NativeFailure) Error() string {
	text := fmt.Sprintf("%s exited %d", f.Program, f.ExitCode)
	if f.Errno != "" {
		text += " (" + f.Errno + ")"
	}
	if f.Reason != "" {
		text += ": " + f.Reason
	}
	return text
}

// Is reports whether target is ErrNativeFailure, or the fs error that
// matches the reported errno.
func (f *NativeFailure) Is(target error) bool {
	switch target {
	case ErrNativeFailure:
		return true
	case fs.ErrNotExist:
		return f.Errno == "ENOENT"
	case fs.ErrPermission:
		return f.Errno == "EACCES" || f.Errno == "EPERM"
	case fs.ErrExist:
		return f.Errno == "EEXIST"
	}
	return false
}

// categoryError is a sentinel of a narrower failure that belongs to a
// category.
type categoryError struct {
	text string
	kind error
}

func (e *categoryError) Error() string { return e.text }

func (e *categoryError) Is(target error) bool { return target == e.kind }

// categories are the error categories.
var categories = []error{ErrInvalidRequest, ErrUnsupported, ErrNotImplemented, ErrImageCapability, ErrEnvironmentUnavailable, ErrNativeFailure}

// classified reports whether err belongs to a category.
func classified(err error) bool {
	for _, kind := range categories {
		if errors.Is(err, kind) {
			return true
		}
	}
	return false
}

// classificationOf returns the classification of err without any native
// output, for an error whose text hides that output: a *NativeFailure
// without its Reason, or the category and details of err. It returns nil
// for an unclassified error.
func classificationOf(err error) error {
	var failure *NativeFailure
	if errors.As(err, &failure) {
		quiet := *failure
		quiet.Reason = ""
		return &quiet
	}
	var operation *OperationError
	if errors.As(err, &operation) && operation.Kind != nil {
		return &OperationError{Kind: operation.Kind, Op: operation.Op, Target: operation.Target, Version: operation.Version,
			Image: operation.Image, Capability: operation.Capability}
	}
	for _, kind := range categories {
		if errors.Is(err, kind) {
			return &OperationError{Kind: kind}
		}
	}
	return nil
}

// quietError is an error whose text hides the native output of its cause;
// it keeps the cause's classification.
type quietError struct {
	visible error
	kept    error
}

func (e *quietError) Error() string { return e.visible.Error() }

func (e *quietError) Unwrap() []error { return []error{e.visible, e.kept} }

// quiet returns visible, keeping the classification of native and its
// context.Canceled or context.DeadlineExceeded; with a nil visible, only
// those. A startup context of native, which is already redacted and
// bounded, wraps visible.
func quiet(visible, native error) error {
	var startup *StartupFailure
	if visible != nil && errors.As(native, &startup) && !errors.As(visible, new(*StartupFailure)) {
		visible = &StartupFailure{Phase: startup.Phase, Targets: startup.Targets, Err: visible}
	}
	kept := classificationOf(native)
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(native, cause) && !errors.Is(visible, cause) {
			kept = errors.Join(kept, cause)
		}
	}
	switch {
	case kept == nil:
		return visible
	case visible == nil:
		return kept
	}
	return &quietError{visible: visible, kept: kept}
}

// classify marks err with kind without changing its text.
func classify(kind, err error) error {
	if err == nil {
		return nil
	}
	return &OperationError{Kind: kind, Err: err}
}

// invalidRequest classifies an argument or state refusal.
func invalidRequest(format string, args ...any) error {
	return newInvalid(fmt.Errorf(format, args...))
}

// newInvalid marks err as a refused request with ErrInvalidRequest and keeps
// err as the cause, as it is, also when it is nil. It is the one construction
// that invalidRequest and the service error contract use.
func newInvalid(err error) error {
	return &OperationError{Kind: ErrInvalidRequest, Err: err}
}

// The refusals of a cluster that lacks what an operation runs on. They are
// the one definition of each in this package.
var (
	errControlUnavailable  = invalidRequest("ceph control container is unavailable")
	errBootstrapIncomplete = invalidRequest("ceph cluster bootstrap is incomplete")
)

// admitControl refuses a command for control when ctx ended or the cluster
// has no such container.
func admitControl(ctx context.Context, control testcontainers.Container) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if control == nil {
		return errControlUnavailable
	}
	return nil
}

// invalid marks err as a refused request.
func invalid(err error) error { return classify(ErrInvalidRequest, err) }

// classifyDispatched classifies a failed Docker call that may have started a
// native command, such as an exec whose final inspection failed after the
// command ran. Its effect is unknown, so a container that is gone or stopped
// is no refused request: that error stays unclassified. A call that ctx
// ended matches ctx's error, and any other failure is the engine's.
func classifyDispatched(ctx context.Context, err error) error {
	if err != nil && ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) &&
		(errdefs.IsNotFound(err) || errdefs.IsConflict(err)) {
		return err
	}
	return classifyDocker(ctx, err)
}

// classifyDocker classifies a failed Docker call: a call that ctx ended stays
// unclassified and matches ctx's error, a container that is gone or not
// running is a refused request, and anything else is the engine's failure.
func classifyDocker(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil && !errors.Is(err, ctx.Err()):
		// A transport that ctx closed may fail without wrapping its error.
		return fmt.Errorf("%w: %w", err, ctx.Err())
	case ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		return err
	case errdefs.IsNotFound(err) || errdefs.IsConflict(err):
		return classify(ErrInvalidRequest, err)
	}
	return classify(ErrEnvironmentUnavailable, err)
}

// A timed-out removal may have succeeded on the Docker host. Its retry can
// report NotFound. Accept only wholly missing resources, preserving unrelated
// errors joined by Terminate hooks or SDK cleanup. Inspect joins before SDK
// wrapper classifiers, which could otherwise hide a non-missing child.
func onlyMissingHostResource(err error) bool {
	if err == nil {
		return true
	}
	for current := err; current != nil; current = errors.Unwrap(current) {
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			hasChild := false
			for _, child := range joined.Unwrap() {
				if child == nil {
					continue
				}
				hasChild = true
				if !onlyMissingHostResource(child) {
					return false
				}
			}
			return hasChild
		}
	}
	return errdefs.IsNotFound(err)
}
