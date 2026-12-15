package harness

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

// Only a direct retention keeps the helper available for another attempt.
// An ambiguous release can stop it, making a second call return nil.
func onlyMountCopies(err error, kind kernelclient.Kind, record, point string) bool {
	u, ok := err.(*kernelclient.UnresolvedError)
	if !ok || len(u.Resources) != 1 || record == "" || point == "" {
		return false
	}
	r := u.Resources[0]
	return r.Kind == kind && r.ID == record &&
		r.Outcome == kernelclient.OutcomeRetained && len(r.Holders) > 0 &&
		len(WithoutInheritedCopies(r.Holders, point)) == 0
}

// RetryMountRelease retries a refused release only while the same record
// reports exclusively inherited mount copies. The caller captures the first
// refusal before retrying. Every retry must recheck the actual mount.
func RetryMountRelease(ctx context.Context, kind kernelclient.Kind, record, point string, err error, terminate func(context.Context) error) error {
	retry, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for onlyMountCopies(err, kind, record, point) {
		select {
		case <-retry.Done():
			return errors.Join(err, retry.Err())
		case <-time.After(250 * time.Millisecond):
		}
		if retry.Err() != nil {
			return errors.Join(err, retry.Err())
		}
		err = terminate(retry)
		if retry.Err() != nil {
			return errors.Join(err, retry.Err())
		}
	}
	return err
}
