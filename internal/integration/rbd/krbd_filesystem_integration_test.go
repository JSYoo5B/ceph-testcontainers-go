//go:build integration && ci_optional && ci_batch_krbd_filesystem

//ci: timeout=75m job-timeout=90 image-roles=essential,client

package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The tests of this batch map through the engine kernel's RBD client and
// mount ext4 or XFS in the engine daemon's mount namespace. They load no module:
// an engine without the rbd driver is reported and skipped, and one without
// ext4 fails. The XFS case skips kernels without XFS. Formatters use
// debian:bookworm-slim with e2fsprogs or a test build with xfsprogs.

func TestKRBDFilesystem(t *testing.T) { testKRBDFilesystem(t) }

func TestHostNetworkKRBDFilesystem(t *testing.T) { testKRBDFilesystem(t, ceph.WithHostNetwork()) }

func TestKRBDFilesystemRefusals(t *testing.T) { testKRBDFilesystemRefusals(t) }

func TestKRBDFilesystemFailures(t *testing.T) { testKRBDFilesystemFailures(t) }

func TestKRBDFilesystemOwnerLoss(t *testing.T) { testKRBDFilesystemOwnerLoss(t) }

func TestKRBDFilesystemClones(t *testing.T) { testKRBDFilesystemClones(t) }

func TestKRBDFilesystemCloneNamespace(t *testing.T) { testKRBDFilesystemCloneNamespace(t) }

func TestHostNetworkKRBDFilesystemClones(t *testing.T) {
	testKRBDFilesystemClones(t, ceph.WithHostNetwork())
}

func TestKRBDFilesystemCloneRefusals(t *testing.T) { testKRBDFilesystemCloneRefusals(t) }

func TestKRBDFilesystemLiveGrowth(t *testing.T) { testKRBDFilesystemLiveGrowth(t) }

// TestKRBDXFS exercises only engines that already register XFS.
func TestKRBDXFS(t *testing.T) { testKRBDXFS(t) }
