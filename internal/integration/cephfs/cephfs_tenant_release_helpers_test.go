//go:build all || integration

package cephfs_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func releaseTenantMount(t *testing.T, ctx context.Context, record, point string, terminate func(context.Context) error) error {
	t.Helper()
	err := terminate(ctx)
	if err != nil {
		t.Logf("CEPHFS_KERNEL_TENANT_RELEASE_ERROR %v", err)
	}
	return harness.RetryMountRelease(ctx, kernelclient.KindCephFSMount, record, point, err, terminate)
}
