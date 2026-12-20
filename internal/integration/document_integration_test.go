//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_topology))))

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs,rgw

package integration_test

import "testing"

func TestTopologyDocument(t *testing.T)        { testTopologyDocument(t) }
func TestTopologyDocumentPartial(t *testing.T) { testTopologyDocumentPartial(t) }
func TestTopologyDocumentRegions(t *testing.T) { testDocumentRegions(t) }
