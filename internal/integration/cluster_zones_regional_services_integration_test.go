package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRegionalZoneServices(t *testing.T) {
	testgate.Docker(t)
	testRegionalZoneServices(t)
}

func TestRegionalInitialServices(t *testing.T) {
	testgate.Docker(t)
	testRegionalInitialServices(t)
}

func TestRegionalPartialServices(t *testing.T) {
	testgate.Docker(t)
	testRegionalPartialServices(t)
}
