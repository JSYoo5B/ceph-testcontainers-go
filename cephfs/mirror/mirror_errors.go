package mirror

import (
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

type cephFSObservationError struct {
	message   string
	cause     error
	permanent bool
}

var errCephFSObservationGuard = multicluster.ErrMirrorGuard

// Only problems from non-selected owned members can become a successful
// per-directory wait. Identity/schema/deadline and selected peer errors never
// use this type. DaemonProblems remains in the successful result.
type cephFSObservationPartialError struct{ problems []error }

func (e *cephFSObservationPartialError) Error() string {
	return "some owned CephFS mirror members are unavailable"
}

func (e *cephFSObservationPartialError) Unwrap() []error { return e.problems }

func (e *cephFSObservationError) Error() string { return e.message }
func (e *cephFSObservationError) Unwrap() error { return e.cause }

func (e *cephFSObservationError) Is(target error) bool {
	return e.permanent && target == errCephFSObservationGuard
}

func cephFSObserveGuard(message string) error {
	return &cephFSObservationError{message: message, permanent: true}
}

// cephFSRefusal refuses a request that the fixture can never serve: a nil
// or terminated mirror, a terminated cluster or a foreign member. It matches
// ceph.ErrInvalidRequest, and it is a permanent guard, so a wait or a watch
// ends on it at once.
func cephFSRefusal(message string) error {
	return &cephFSObservationError{message: message, cause: servicehook.Invalid(errors.New(message)), permanent: true}
}

// errCephFSMirrorTerminated refuses every request to a terminated mirror.
func errCephFSMirrorTerminated() error { return cephFSRefusal("CephFS mirror has been terminated") }

func cephFSObserveQuery(operation string, cause error) error {
	return &cephFSObservationError{message: operation + " failed", cause: cause}
}

// IsObservationGuard reports whether err contains a permanent RBD or CephFS
// mirror observation failure, including one joined with a query failure.
// Stop polling on a guard. A query failure alone is retryable while the
// context permits. Check cancellation and unrelated errors separately.
//
//purpose:observation
func IsObservationGuard(err error) bool { return errors.Is(err, multicluster.ErrMirrorGuard) }
