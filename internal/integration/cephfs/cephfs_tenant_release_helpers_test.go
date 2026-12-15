//go:build all || integration

package cephfs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// Only a direct retention keeps the helper available for another attempt.
// An ambiguous release can stop it, making a second call return nil.
func tenantMountCopies(err error, record, point string) bool {
	u, ok := err.(*kernelclient.UnresolvedError)
	if !ok || len(u.Resources) != 1 || record == "" || point == "" {
		return false
	}
	r := u.Resources[0]
	return r.Kind == kernelclient.KindCephFSMount && r.ID == record &&
		r.Outcome == kernelclient.OutcomeRetained && len(r.Holders) > 0 &&
		len(harness.WithoutInheritedCopies(r.Holders, point)) == 0
}

func releaseTenantMount(t *testing.T, ctx context.Context, record, point string, terminate func(context.Context) error) error {
	t.Helper()
	err := terminate(ctx)
	if !tenantMountCopies(err, record, point) {
		return err
	}
	t.Logf("CEPHFS_KERNEL_TENANT_RETAINED %v", err)
	retry, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for tenantMountCopies(err, record, point) {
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
