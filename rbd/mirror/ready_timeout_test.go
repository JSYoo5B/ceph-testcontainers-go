package mirror

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

func TestReceiverDaemonWaitsOneMinute(t *testing.T) {
	clustertest.CheckReadyTimeout(t, time.Minute, 1, daemonStart(TimingProfile{}, "client.rbd-mirror.tc")...)
}
