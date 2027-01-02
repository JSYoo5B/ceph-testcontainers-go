package rgw

import (
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

func TestGatewayWaitsForTheWholeStartupTimeout(t *testing.T) {
	const timeout = 10 * time.Minute
	for _, host := range []bool{false, true} {
		for _, secure := range []bool{false, true} {
			t.Run(fmt.Sprintf("host=%t/TLS=%t", host, secure), func(t *testing.T) {
				cluster := testCluster(nil, testhelper.TestConfig{HostNetwork: host, PublicAddress: "127.0.0.1", StartupTimeout: timeout}, nil)
				config, waits := Config{Name: "ready"}, 1
				var listener *tlsListener
				if secure {
					config.TLS, waits = testRGWTLSMaterial(t), 2
					listener = newTLSListener(config.TLS)
				}
				clustertest.CheckReadyTimeout(t, timeout, waits, namedDaemonOptions(cluster, testFacts(t, cluster), gwbase.Ports{HTTP: 41301, TLS: 41302}, config, listener)...)
			})
		}
	}
}
