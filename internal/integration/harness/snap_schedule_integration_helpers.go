package harness

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// WaitSnapSchedule waits until the snap_schedule module of the active MGR
// answers for filesystem. A MGR is active before its modules answer.
func WaitSnapSchedule(t *testing.T, ctx context.Context, cluster *ceph.Container, filesystem string) {
	t.Helper()
	var last error
	if _, err := Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probe context.Context) (struct{}, bool, error) {
		_, err := cluster.Ceph(probe, "fs", "snap-schedule", "list", "/", "--fs", filesystem, "--format", "json")
		if err != nil {
			last = err
		}
		return struct{}{}, err == nil, nil
	}); err != nil {
		t.Fatalf("snap_schedule did not answer: %v; last command failure: %v", err, last)
	}
}
