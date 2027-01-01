package cephfs_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

const testImage = "ghcr.io/jsyoo5b/ceph-testcontainers-all:official-20.2.6"

// The service default joins the composition that Run validates before it
// creates any network or container, so a cluster without OSDs is refused.
func TestRunRequiresStorageForItsDefaultService(t *testing.T) {
	// A canceled context stops Run before Docker if the check is missing.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cluster, err := cephfs.Run(ctx, testImage, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()))
	if cluster != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "WithNoInitialOSDs requires no initial user pools") {
		t.Fatalf("Run of a cluster without storage: %v, %v", cluster, err)
	}
}
