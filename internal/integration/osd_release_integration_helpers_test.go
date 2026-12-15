//go:build all || integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// A clean PG can still map to the outgoing OSD. Only a successful plain
// safe-to-destroy command authorizes the external actor to stop it.
func stopOSDForExternalPurge(ctx context.Context, id string,
	command func(context.Context, ...string) ([]byte, error),
	stop func(context.Context, *time.Duration) error,
) error {
	safety, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var last error
	for safety.Err() == nil {
		_, err := command(safety, "osd", "safe-to-destroy", id)
		if safety.Err() != nil {
			last = errors.Join(last, err)
			break
		}
		if err == nil {
			grace := time.Second
			return stop(ctx, &grace)
		}
		var failure *ceph.NativeFailure
		if !errors.As(err, &failure) || failure.Errno != "EBUSY" {
			return err
		}
		last = err
		select {
		case <-safety.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("waiting for osd.%s safe-to-destroy: %w", id, errors.Join(safety.Err(), last))
}
