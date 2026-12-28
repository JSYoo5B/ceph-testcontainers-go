package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestManagerWatchReportsFailoverAndServiceAdvertisement(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testManagerWatch(t)
}
