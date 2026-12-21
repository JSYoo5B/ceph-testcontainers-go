//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_topology))))

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs,rgw

package integration_test

import "testing"

func TestRegionalZoneServices(t *testing.T) { testRegionalZoneServices(t) }

func TestRegionalInitialServices(t *testing.T) { testRegionalInitialServices(t) }

func TestRegionalPartialServices(t *testing.T) { testRegionalPartialServices(t) }
