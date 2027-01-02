package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkMultiClusterRGWMultisite(t *testing.T) {
	testgate.Docker(t)
	testMultiClusterRGWMultisite(t, ceph.WithHostNetwork())
}
