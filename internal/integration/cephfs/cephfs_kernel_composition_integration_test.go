//go:build integration && ci_optional && ci_batch_cephfs_kernel_mount

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs

package cephfs_test

import "testing"

// These tests compose cephfs/kernelmount with the subvolume, authorization,
// quota, snapshot and clone APIs for ordinary SUTs. Like the rest of the
// batch they load no module and skip on an engine without the ceph
// filesystem type.

func TestCephFSKernelMountTenants(t *testing.T) { testCephFSKernelMountTenants(t) }

func TestCephFSKernelMountByteQuota(t *testing.T) { testCephFSKernelMountByteQuota(t) }

func TestCephFSKernelMountFileQuota(t *testing.T) { testCephFSKernelMountFileQuota(t) }

func TestCephFSKernelMountSeededClone(t *testing.T) { testCephFSKernelMountSeededClone(t) }

func TestCephFSKernelMountQuiesce(t *testing.T) { testCephFSKernelMountQuiesce(t) }
