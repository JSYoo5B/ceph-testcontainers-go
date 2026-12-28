package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// These tests compose cephfs/kernelmount with the subvolume, authorization,
// quota, snapshot and clone APIs for ordinary SUTs. Like the rest of the
// batch they load no module and skip on an engine without the ceph
// filesystem type.

func TestCephFSKernelMountTenants(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountTenants(t)
}

func TestCephFSKernelMountByteQuota(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountByteQuota(t)
}

func TestCephFSKernelMountFileQuota(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountFileQuota(t)
}

func TestCephFSKernelMountSeededClone(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountSeededClone(t)
}

func TestCephFSKernelMountQuiesce(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountQuiesce(t)
}
