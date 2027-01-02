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
