package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// It counts every container and volume of the Docker engine, so it never
// runs in parallel with other tests.
func TestCrashMetadata(t *testing.T) {
	testgate.Docker(t)
	testCrashMetadata(t)
}
