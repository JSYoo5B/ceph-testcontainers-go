package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestPreflightDashboardImageMatchesOperation(t *testing.T) {
	testgate.Docker(t)
	testPreflightDashboardImageMatchesOperation(t)
}

func TestPreflightDashboardImageCancellationReleasesFixture(t *testing.T) {
	testgate.Docker(t)
	testPreflightDashboardImageCancellationReleasesFixture(t)
}

func TestMGRImageOfficialSlot(t *testing.T) {
	testgate.Docker(t)
	testMGRImageOfficialSlot(t)
}

func TestMGRImageWithoutEssentialManager(t *testing.T) {
	testgate.Docker(t)
	testMGRImageWithoutEssentialManager(t)
}

func TestMGRImageConsumerModule(t *testing.T) {
	testgate.Docker(t)
	testMGRImageConsumerModule(t)
}

func TestMGRImageOtherReleaseNeverStarts(t *testing.T) {
	testgate.Docker(t)
	testMGRImageOtherReleaseNeverStarts(t)
}
