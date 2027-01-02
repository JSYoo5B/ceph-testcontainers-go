package ceph

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
)

// nativeError is an error whose text names each Docker or container
// implementation failure in it only by its kind; Unwrap returns the original
// error.
type nativeError struct {
	text string
	err  error
}

func (e *nativeError) Error() string { return e.text }

func (e *nativeError) Unwrap() error { return e.err }

// safeNativeError replaces the text of every supervised.BackendError in err,
// which Docker or the caller's container type wrote and which may quote the
// command or its output, by its operation and kind.
func safeNativeError(err error) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	safe := text
	var visit func(error)
	visit = func(err error) {
		switch e := err.(type) {
		case *supervised.BackendError:
			safe = strings.ReplaceAll(safe, e.Error(), e.Op+": "+backendKind(e.Err))
		case interface{ Unwrap() []error }:
			for _, inner := range e.Unwrap() {
				if inner != nil {
					visit(inner)
				}
			}
		case interface{ Unwrap() error }:
			if inner := e.Unwrap(); inner != nil {
				visit(inner)
			}
		}
	}
	visit(err)
	if safe == text {
		return err
	}
	return &nativeError{text: safe, err: err}
}

// backendKind names the kind of a Docker or container implementation error.
func backendKind(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded.Error()
	case errdefs.IsNotFound(err):
		return "the container does not exist"
	case errdefs.IsConflict(err):
		return "the container is not running, or is paused"
	}
	return "Docker or the container implementation failed, and errors.Unwrap returns its error"
}

// nativeLaunchError classifies a supervisor that could not start the
// command: a container without python3, a program that does not exist or is
// not executable, and one refused for want of a process or memory or by a
// security policy. It returns nil for any other error. where names the
// container in the messages, which never name the program: errors never
// contain the arguments. err must already be safe to show.
func nativeLaunchError(label, where string, err error) error {
	var exit *supervised.ExitError
	switch {
	case supervised.MissingPython(err):
		return &OperationError{Kind: ErrImageCapability, Op: label, Capability: "python3",
			Err: fmt.Errorf("%s cannot run python3, which the supervisor needs: %w", where, err)}
	case errors.As(err, &exit) && exit.Code == supervised.LaunchFailedExit:
		return &OperationError{Kind: ErrImageCapability, Op: label,
			Err: fmt.Errorf("the program could not be started in %s, for example because it does not exist or is not executable", where)}
	case errors.As(err, &exit) && exit.Code == supervised.LaunchUnavailableExit:
		return &OperationError{Kind: ErrEnvironmentUnavailable, Op: label,
			Err: fmt.Errorf("the program could not be started in %s for want of a process or memory, or because a security policy refused it", where)}
	}
	return nil
}

// classifyNativeBackend classifies a failed Docker call of a native command
// whose context has not ended. Before the command was dispatched, a container
// that is gone, stopped or paused refuses the request; afterwards the
// command may have run, so that error stays unclassified. Any other failure
// is the engine's. An error already classified, or one of the supervisor's
// own, keeps its meaning.
func classifyNativeBackend(err error, dispatched bool) error {
	var backend *supervised.BackendError
	switch {
	case !errors.As(err, &backend) || classified(err):
		return err
	case (errdefs.IsNotFound(backend.Err) || errdefs.IsConflict(backend.Err)) && dispatched:
		return err
	case errdefs.IsNotFound(backend.Err) || errdefs.IsConflict(backend.Err):
		return classify(ErrInvalidRequest, err)
	case errors.Is(backend.Err, context.Canceled) || errors.Is(backend.Err, context.DeadlineExceeded):
		return err
	}
	return classify(ErrEnvironmentUnavailable, err)
}
