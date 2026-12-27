//go:build integration && ci_optional && ci_batch_cephfs_kernel_mount

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs

package cephfs_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The tests of this batch mount through the engine kernel's CephFS client.
// They load no module: an engine without the ceph filesystem type is
// reported and skipped. On Docker Desktop, load operator-supplied modules
// first with scripts/desktop/module_setup.py.

func TestCephFSKernelMount(t *testing.T) { testCephFSKernelMount(t) }

func TestHostNetworkCephFSKernelMount(t *testing.T) { testCephFSKernelMount(t, ceph.WithHostNetwork()) }

func TestCephFSKernelMountRefusals(t *testing.T) { testCephFSKernelMountRefusals(t) }

func TestCephFSKernelMountKeyType(t *testing.T) { testCephFSKernelMountKeyType(t) }

func TestCephFSKernelMountDisplaced(t *testing.T) { testCephFSKernelMountDisplaced(t) }

func TestCephFSKernelMountHelperNetwork(t *testing.T) { testCephFSKernelMountHelperNetwork(t) }

func TestCephFSKernelMountTwoRanks(t *testing.T) { testCephFSKernelMountTwoRanks(t) }
