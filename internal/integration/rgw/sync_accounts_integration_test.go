package rgw_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMultiClusterRGWAccountRootSync(t *testing.T) {
	testgate.Docker(t)
	testRGWAccountRootSync(t)
}

func TestHostNetworkMultiClusterRGWAccountRootSync(t *testing.T) {
	testgate.Docker(t)
	testRGWAccountRootSync(t, ceph.WithHostNetwork())
}
