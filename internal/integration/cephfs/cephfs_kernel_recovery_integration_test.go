//go:build integration && ci_optional && ci_batch_cephfs_kernel_mount

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs

package cephfs_test

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
	"testing"
)

// These tests keep kernel-mounted SUTs across an MDS standby takeover and
// across the fencing of one kernel client.

func TestCephFSKernelMountMDSTakeover(t *testing.T) { testCephFSKernelMountMDSTakeover(t) }

func TestCephFSKernelMountEviction(t *testing.T) {
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			var opts []testcontainers.ContainerCustomizer
			if mode.Host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			t.Run("default", func(t *testing.T) { compareEviction(t, "", opts...) })
			t.Run("clean", func(t *testing.T) { compareEviction(t, "clean", opts...) })
		})
	}
}
