package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMultiClusterRGWZonegroupsAndRemovalTopology(t *testing.T) {
	testgate.Docker(t)
	testRGWZonegroupsAndRemovalTopology(t, false)
}
