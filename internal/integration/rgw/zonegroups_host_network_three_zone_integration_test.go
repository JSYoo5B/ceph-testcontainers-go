package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkMultiClusterRGWThreeZoneTopology(t *testing.T) {
	testgate.Docker(t)
	testRGWThreeZoneTopology(t, true)
}
