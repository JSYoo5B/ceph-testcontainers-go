package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestPreflightZoneImageMatchesOperation(t *testing.T) {
	testgate.Docker(t)
	testPreflightZoneImageMatchesOperation(t)
}
