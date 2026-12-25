//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_regional_zones))))

//ci: timeout=45m job-timeout=60 image-roles=essential,client

package integration_test

import "testing"

func TestRegionalZoneTopology(t *testing.T) {
	testRegionalZoneTopology(t)
}

func TestRegionalZoneFailedSetup(t *testing.T) {
	testRegionalZoneFailedSetup(t)
}

func TestRegionalZoneRouteOwnership(t *testing.T) {
	testRegionalZoneRouteOwnership(t)
}

func TestRegionalZoneAttachmentDrift(t *testing.T) {
	testRegionalZoneAttachmentDrift(t)
}

func TestRegionalZonePoolAndVolumeMonitor(t *testing.T) {
	testRegionalZonePoolAndVolumeMonitor(t)
}

func TestRegionalZoneFailover(t *testing.T) { testRegionalZoneFailover(t) }

func TestRegionalZoneLeaseOwnership(t *testing.T) { testRegionalZoneLeaseOwnership(t) }

func TestRegionalZoneMonitorAddress(t *testing.T) { testRegionalZoneMonitorAddress(t) }

func TestRegionalZoneMonitorStartFailure(t *testing.T) { testRegionalZoneMonitorStartFailure(t) }
