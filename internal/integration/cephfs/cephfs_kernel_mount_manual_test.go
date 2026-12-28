package cephfs_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The tests of this batch mount through the engine kernel's CephFS client.
// They load no module: an engine without the ceph filesystem type is
// reported and skipped. On Docker Desktop, load operator-supplied modules
// first with scripts/desktop/module_setup.py.

func TestCephFSKernelMount(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMount(t)
}

func TestHostNetworkCephFSKernelMount(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMount(t, ceph.WithHostNetwork())
}

func TestCephFSKernelMountRefusals(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountRefusals(t)
}

func TestCephFSKernelMountKeyType(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountKeyType(t)
}

func TestCephFSKernelMountDisplaced(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountDisplaced(t)
}

func TestCephFSKernelMountHelperNetwork(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountHelperNetwork(t)
}

func TestCephFSKernelMountTwoRanks(t *testing.T) {
	testgate.Manual(t)
	testCephFSKernelMountTwoRanks(t)
}
