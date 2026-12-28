package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// This batch needs both the kernel CephFS client and FUSE admission.
func TestCephFSMixedClientMDSTakeover(t *testing.T) {
	testgate.Manual(t)
	testCephFSMixedClientMDSTakeover(t)
}
