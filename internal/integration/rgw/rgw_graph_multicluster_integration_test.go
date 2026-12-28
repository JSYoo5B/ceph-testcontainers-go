package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMultiClusterRGWThreeZoneTopology(t *testing.T) {
	testgate.Docker(t)
	testRGWThreeZoneTopology(t, false)
}
