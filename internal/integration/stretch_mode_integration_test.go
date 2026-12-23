//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_stretch_mode))))

//ci: timeout=45m job-timeout=60 image-roles=essential,client

package integration_test

import "testing"

func TestStretchModeSiteOutage(t *testing.T) { testStretchModeSiteOutage(t) }

func TestStretchModeTopologyChanges(t *testing.T) { testStretchModeTopologyChanges(t) }
