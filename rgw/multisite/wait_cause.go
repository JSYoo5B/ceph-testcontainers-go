package multisite

import (
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
)

// endedBy is the error of a wait that ended with its context: ended, together
// with cause, the last read failure, unless cause carries ended already.
func endedBy(ended, cause error) error {
	if cause == nil {
		return ended
	}
	kept := multicluster.EndedCause{Ended: ended, Err: cause}
	if errors.Is(cause, ended) {
		return kept
	}
	return errors.Join(ended, kept)
}
