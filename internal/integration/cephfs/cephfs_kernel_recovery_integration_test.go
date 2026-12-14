//go:build integration && ci_optional && ci_batch_cephfs_kernel_mount

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs

package cephfs_test

import "testing"

// These tests keep kernel-mounted SUTs across an MDS standby takeover and
// across the fencing of one kernel client.

func TestCephFSKernelMountMDSTakeover(t *testing.T) { testCephFSKernelMountMDSTakeover(t) }

func TestCephFSKernelMountEviction(t *testing.T) { testCephFSKernelMountEviction(t) }
