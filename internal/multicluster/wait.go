package multicluster

import (
	"context"
	"errors"
	"fmt"
)

// RetainWaitQueryCause handles a caller-context-only failure, which has no new independent native query cause.
// Retain an earlier exposed cause without changing inner-attempt timeouts,
// mixed errors, permanent guards, or newer successful observations.
func RetainWaitQueryCause(ctx context.Context, previous, current error) error {
	if ctx.Err() != nil && previous != nil && waitContextOnlyError(current) {
		return errors.Join(previous, current)
	}
	return current
}

// EndedCause is the last read failure Err of a wait that ended with its
// context's error Ended. It matches what Err matches, except that a context
// error of an earlier attempt, such as its own time limit, does not make the
// wait match another context error than Ended. A nil Err prints as <nil> and
// matches nothing.
type EndedCause struct{ Ended, Err error }

func (c EndedCause) Error() string { return fmt.Sprint(c.Err) }

func (c EndedCause) Is(target error) bool {
	if (target == context.Canceled || target == context.DeadlineExceeded) && !errors.Is(c.Ended, target) {
		return false
	}
	return errors.Is(c.Err, target)
}

func (c EndedCause) As(target any) bool { return errors.As(c.Err, target) }

// JoinEnded joins the error ended of a wait's context with its last read
// failure, which can be nil.
func JoinEnded(ended, err error) error {
	if err == nil {
		return ended
	}
	return errors.Join(ended, EndedCause{ended, err})
}

func waitContextOnlyError(err error) bool {
	return EveryBranch(err, func(leaf error) bool {
		return leaf == context.Canceled || leaf == context.DeadlineExceeded
	})
}
