package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRGWStableEndpoint(t *testing.T) {
	testgate.Docker(t)
	testRGWStableEndpoint(t)
}
