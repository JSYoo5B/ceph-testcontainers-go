package rgw_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRGWUserPlacementPolicy(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWUserPlacementPolicy(t)
}

func TestHostNetworkRGWUserPlacementPolicy(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWUserPlacementPolicy(t, ceph.WithHostNetwork())
}
