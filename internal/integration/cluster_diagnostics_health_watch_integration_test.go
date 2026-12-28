package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHealthWatchReportsOSDDownMutedAndCleared(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testHealthWatch(t)
}
