package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The tests of this batch map through the engine kernel's RBD client. They
// load no module: an engine without the rbd driver is reported and skipped.
// On Docker Desktop, load operator-supplied modules first with
// scripts/desktop/module_setup.py.

func TestKRBDFixture(t *testing.T) {
	testgate.Manual(t)
	testKRBDFixture(t)
}

func TestKRBDNamespace(t *testing.T) {
	testgate.Manual(t)
	testKRBDNamespace(t)
}

func TestHostNetworkKRBDFixture(t *testing.T) {
	testgate.Manual(t)
	testKRBDFixture(t, ceph.WithHostNetwork())
}

func TestKRBDRefusals(t *testing.T) {
	testgate.Manual(t)
	testKRBDRefusals(t)
}

func TestKRBDKeyType(t *testing.T) {
	testgate.Manual(t)
	testKRBDKeyType(t)
}

func TestKRBDDeviceReuse(t *testing.T) {
	testgate.Manual(t)
	testKRBDDeviceReuse(t)
}

func TestKRBDHelperNetwork(t *testing.T) {
	testgate.Manual(t)
	testKRBDHelperNetwork(t)
}

func TestKRBDLiveGrowth(t *testing.T) {
	testgate.Manual(t)
	testKRBDLiveGrowth(t)
}

func TestKRBDFencedWriterHandover(t *testing.T) {
	testgate.Manual(t)
	testKRBDFencedWriterHandover(t)
}
