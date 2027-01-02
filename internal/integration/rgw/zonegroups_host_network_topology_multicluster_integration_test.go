package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkMultiClusterRGWInitialZonegroupsTopology(t *testing.T) {
	testgate.Docker(t)
	testRGWInitialZonegroupsTopology(t, true)
}
