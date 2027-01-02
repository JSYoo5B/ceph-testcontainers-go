package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

// These tests keep kernel-mounted SUTs across an MDS standby takeover and
// across the fencing of one kernel client. The engine kernel needs the ceph
// module loaded.

func TestCephFSKernelMountMDSTakeover(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountMDSTakeover(t)
}

func TestCephFSKernelMountEviction(t *testing.T) {
	testgate.Manual(t)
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
