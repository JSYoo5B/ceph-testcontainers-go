//go:build all || integration

package harness

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// SwapGatewayContainer puts seam, a wrapper that injects a fault around the
// gateway's container, in gateway.Container and registers it as cluster's
// service of the gateway: typed operations run only through the container
// handle that the cluster registered. The returned function puts the
// original container back in both.
func SwapGatewayContainer(cluster *ceph.Container, gateway *rgw.Gateway, seam testcontainers.Container) func() {
	service := "rgw"
	if gateway.GatewayName != "default" {
		service += ":" + gateway.GatewayName
	}
	original := gateway.Container
	record := func(ctr testcontainers.Container) {
		mu := testhelper.TestState(cluster).Mutex
		mu.Lock()
		defer mu.Unlock()
		gateway.Container = ctr
		testhelper.TestRecordService(cluster, service, ctr)
	}
	record(seam)
	return func() { record(original) }
}
