//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_topology_documents))))

//ci: timeout=30m job-timeout=40 image-roles=essential,client,cephfs,rgw

package integration_test

import "testing"

func TestFixtureConfig(t *testing.T)        { testFixtureConfig(t) }
func TestFixtureConfigPartial(t *testing.T) { testFixtureConfigPartial(t) }
func TestFixtureConfigRegions(t *testing.T) { testDocumentRegions(t) }
