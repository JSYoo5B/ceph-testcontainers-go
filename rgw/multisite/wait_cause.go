package multisite

import (
	"context"
	"errors"
	"fmt"
)

// endedCause is the last read failure of a wait that ended with its context's
// error ended. It matches what err matches, except that the time limit of one
// attempt does not make a wait that the caller canceled match
// context.DeadlineExceeded. A nil err prints as <nil> and matches nothing.
type endedCause struct{ ended, err error }

func (c endedCause) Error() string { return fmt.Sprint(c.err) }

func (c endedCause) Is(target error) bool {
	if target == context.DeadlineExceeded && !errors.Is(c.ended, target) {
		return false
	}
	return errors.Is(c.err, target)
}

func (c endedCause) As(target any) bool { return errors.As(c.err, target) }

// endedBy is the error of a wait that ended with its context: ended, together
// with cause, the last read failure, unless cause carries ended already.
func endedBy(ended, cause error) error {
	if cause == nil {
		return ended
	}
	kept := endedCause{ended, cause}
	if errors.Is(cause, ended) {
		return kept
	}
	return errors.Join(ended, kept)
}
