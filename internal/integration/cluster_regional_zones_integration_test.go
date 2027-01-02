package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRegionalZoneTopology(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneTopology(t)
}

func TestRegionalZoneFailedSetup(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneFailedSetup(t)
}

func TestRegionalZoneRouteOwnership(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneRouteOwnership(t)
}

func TestRegionalZoneAttachmentDrift(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneAttachmentDrift(t)
}

func TestRegionalZonePoolAndVolumeMonitor(t *testing.T) {
	testgate.Docker(t)
	testRegionalZonePoolAndVolumeMonitor(t)
}

func TestRegionalZoneMonitorDetach(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneMonitorDetach(t)
}

func TestRegionalZoneDaemonExits(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneDaemonExits(t)
}

func TestRegionalZoneFailover(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneFailover(t)
}

func TestRegionalZoneLeaseOwnership(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneLeaseOwnership(t)
}

func TestRegionalZoneMonitorAddress(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneMonitorAddress(t)
}

func TestRegionalZoneMonitorStartFailure(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneMonitorStartFailure(t)
}
