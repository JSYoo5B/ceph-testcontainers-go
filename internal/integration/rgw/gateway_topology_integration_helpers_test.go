package rgw_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// topologyWatchers returns the RADOS client IDs that watch the default zone's
// control objects. Every gateway of the zone watches all of them, and a
// metadata change waits for each watcher to answer.
func topologyWatchers(t *testing.T, ctx context.Context, cluster *ceph.Container) map[uint64]bool {
	t.Helper()
	ids := map[uint64]bool{}
	for i := range 8 { // rgw_num_control_oids
		watchers, err := harness.ObserveCluster(cluster).ObjectWatchers(ctx, "default.rgw.control", "", fmt.Sprintf("notify.%d", i))
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range watchers {
			ids[w.ClientID] = true
		}
	}
	return ids
}

// topologyLifecycleConfig lets the gateways' lifecycle workers run at any
// hour. By default they run from midnight to 06:00 only, and the gateways of a
// zone compete for the same lifecycle shards then, which delays their exit.
func topologyLifecycleConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "lifecycle.conf")
	if err := os.WriteFile(path, []byte("[client.admin]\nrgw_lifecycle_work_time = 00:00-23:59\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}
