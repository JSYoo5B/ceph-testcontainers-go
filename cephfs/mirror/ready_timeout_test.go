package mirror

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

func TestMirrorDaemonWaitsTwoMinutes(t *testing.T) {
	roster := cephFSDaemonRoster{sourceID: "mirror"}
	clustertest.CheckReadyTimeout(t, 2*time.Minute, 1, roster.customizers(&ceph.Container{}, "", nil)...)
}
