package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// This exercises RGW's native HTTP multisite replication. It never copies an
// object through the host or shares an OSD between the independent clusters.
func TestMultiClusterRGWMultisite(t *testing.T) {
	testgate.Docker(t)
	testMultiClusterRGWMultisite(t)
}
