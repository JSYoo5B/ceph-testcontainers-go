package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRBDZoneLocality(t *testing.T) {
	testgate.Docker(t)
	testRBDZoneLocality(t)
}
