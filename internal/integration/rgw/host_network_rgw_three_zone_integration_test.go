package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkRGWThreeZoneTopology(t *testing.T) {
	testgate.Docker(t)
	testRGWThreeZoneTopology(t, true)
}
