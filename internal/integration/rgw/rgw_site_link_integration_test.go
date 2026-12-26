//go:build all || (integration && multicluster && (!ci || (ci_multicluster && (!ci_batch || ci_batch_rgw_site_link))))

//ci: timeout=60m job-timeout=70 image-roles=essential,client,rgw

package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func TestRegionalRGWMultisite(t *testing.T) {
	for _, name := range []string{"regional", "mixed"} {
		t.Run(name, func(t *testing.T) {
			source, _ := harness.SiteCluster(t, true)
			destination, _ := harness.SiteCluster(t, name == "regional")
			runMultisitePair(t, source, destination, true)
		})
	}
}
