package ceph

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// observationSession is one FSID-pinned read of the cluster: the control
// container and the original bootstrap FSID, captured once under the
// topology lock, so the reads of one observation never switch to a
// replacement control or adopt a native identity. Its errors are static
// texts that name subject and omit native output, which can contain secrets;
// they keep the native error's classification and the context's cause. A
// terminated cluster and a valid FSID of another cluster are marked with
// endObservation: a one-shot query removes the mark, a watch ends.
type observationSession struct {
	control testcontainers.Container
	fsid    string
	bound   time.Duration
	subject string
}

// observationSession captures the session of one observation named subject.
// The caller holds c.mu.
func (c *Container) observationSession(ctx context.Context, subject string) (observationSession, error) {
	if c.closed {
		return observationSession{}, endObservation(errClusterTerminated, errClusterTerminated)
	}
	control, err := c.conn().controlContainer(ctx)
	if err != nil {
		return observationSession{}, err
	}
	if control == nil {
		return observationSession{}, clientOperationError(ctx, "ceph control container is unavailable", errControlUnavailable)
	}
	fsid, err := c.originalFSID(ctx)
	if err != nil {
		return observationSession{}, err
	}
	return observationSession{control: control, fsid: fsid, bound: c.settings.startupTimeout, subject: subject}, nil
}

// originalFSID returns the FSID of the confirmed original bootstrap
// configuration, waiting for the bootstrap record no longer than ctx allows.
func (c *Container) originalFSID(ctx context.Context) (string, error) {
	identity, err := c.bootstrap.identity(ctx)
	if err != nil {
		return "", err
	}
	if identity.err != nil || !identity.confirmed {
		return "", clientOperationError(ctx, "ceph original bootstrap identity is unavailable", identity.err)
	}
	return identity.fsid, nil
}

// query runs one Ceph CLI read in the captured control container.
func (s observationSession) query(ctx context.Context, args ...string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := controlCLI(ctx, s.control, args...)
	if err != nil || ctx.Err() != nil {
		subject := s.subject
		if subject == "pool PGs" && len(args) > 0 {
			// Use only fixed command names. Neither the pool argument nor
			// the native reason belongs in an observation error.
			switch args[0] {
			case "fsid":
				subject += " (fsid)"
			case "osd":
				subject += " (osd dump)"
			case "pg":
				subject += " (pg ls-by-pool)"
			}
			var failure *NativeFailure
			if errors.As(err, &failure) {
				subject += fmt.Sprintf(" exit %d", failure.ExitCode)
			}
		}
		return nil, clientOperationError(ctx, "observe "+subject+": native query failed", err)
	}
	return data, nil
}

// decodeFailed is the static error of a native reply that does not decode.
// The caller marks it with endObservation when the reply proves the target
// is gone.
func (s observationSession) decodeFailed(ctx context.Context, err error) error {
	return clientOperationError(ctx, "decode native "+s.subject+" failed", err)
}

// checkFSID refuses a native FSID other than the captured original one.
func (s observationSession) checkFSID(ctx context.Context) error {
	data, err := s.query(ctx, "fsid")
	if err != nil {
		return err
	}
	native := strings.TrimSpace(string(data))
	if !naming.ValidUUID(native, naming.CanonicalUUID) || native != s.fsid {
		failure := clientOperationError(ctx, "native "+s.subject+" FSID differs from the original cluster", nil)
		if foreignFSID(native, s.fsid) {
			return endObservation(failure, invalid(errForeignFSID))
		}
		return failure
	}
	return ctx.Err()
}
