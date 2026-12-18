package cephfs_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

const testImage = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-all"

// The service default joins the composition that Run validates before it
// creates any network or container, so a cluster without OSDs is refused.
func TestRunRequiresStorageForItsDefaultService(t *testing.T) {
	cluster, err := cephfs.Run(context.Background(), testImage, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()))
	if err == nil || cluster != nil {
		t.Fatalf("Run accepted a cluster without storage: %v", err)
	}
}
