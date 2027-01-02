package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMultiClusterRegionalRGWMultisite(t *testing.T) {
	testgate.Docker(t)
	rgwImage := harness.RGWImage(t)
	for _, name := range []string{"regional", "mixed"} {
		t.Run(name, func(t *testing.T) {
			source, _ := harness.SiteCluster(t, true)
			destination, _ := harness.SiteCluster(t, name == "regional")
			runMultisitePair(t, rgwImage, source, destination, true)
		})
	}
}
