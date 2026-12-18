//go:build integration && ci_optional && ci_batch_krbd_fixture

//ci: timeout=40m job-timeout=50 image-roles=essential,client

package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The tests of this batch map through the engine kernel's RBD client. They
// load no module: an engine without the rbd driver is reported and skipped.
// On Docker Desktop, load operator-supplied modules first with
// scripts/desktop/module_setup.py.

func TestKRBDFixture(t *testing.T) { testKRBDFixture(t) }

func TestKRBDNamespace(t *testing.T) { testKRBDNamespace(t) }

func TestHostNetworkKRBDFixture(t *testing.T) { testKRBDFixture(t, ceph.WithHostNetwork()) }

func TestKRBDRefusals(t *testing.T) { testKRBDRefusals(t) }

func TestKRBDKeyType(t *testing.T) { testKRBDKeyType(t) }

func TestKRBDDeviceReuse(t *testing.T) { testKRBDDeviceReuse(t) }

func TestKRBDHelperNetwork(t *testing.T) { testKRBDHelperNetwork(t) }

func TestKRBDLiveGrowth(t *testing.T) { testKRBDLiveGrowth(t) }

func TestKRBDFencedWriterHandover(t *testing.T) { testKRBDFencedWriterHandover(t) }
