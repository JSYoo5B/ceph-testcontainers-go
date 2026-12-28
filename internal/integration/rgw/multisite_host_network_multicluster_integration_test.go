package rgw_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkRGWMultisite(t *testing.T) {
	testgate.Docker(t)
	testMultiClusterRGWMultisite(t, ceph.WithHostNetwork())
}
