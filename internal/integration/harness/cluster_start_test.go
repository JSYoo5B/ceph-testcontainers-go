package harness

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

// One start fails with a partial cluster, one without any, and one succeeds.
// Every cluster that exists must be removed, and no start may wait for another.
func TestStartTogetherRemovesEveryClusterWhenOneFails(t *testing.T) {
	failure := errors.New("no quorum")
	controls := []*clustertest.TerminateRecorder{{}, {}, nil}
	var arrived = make(chan struct{}, len(controls))
	release := make(chan struct{})
	go func() {
		for range controls {
			<-arrived
		}
		close(release)
	}()
	var err error
	t.Run("start", func(t *testing.T) {
		_, err = startTogether(len(controls), func(i int) (*ceph.Container, error) {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-time.After(10 * time.Second):
				return nil, errors.New("the starts did not run at the same time")
			}
			if controls[i] == nil {
				return nil, context.DeadlineExceeded
			}
			cluster := testhelper.TestCluster(controls[i], testhelper.TestConfig{})
			if i == 1 {
				return cluster, failure
			}
			return cluster, nil
		}, func(cluster *ceph.Container) { cleanupCluster(t, cluster, time.Minute) })
		for i, control := range controls[:2] {
			if control.Calls != 0 {
				t.Errorf("cluster %d was removed before the test ended", i)
			}
		}
	})
	if !errors.Is(err, failure) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "number 1: no quorum") {
		t.Errorf("error %v, want both failures with their number", err)
	}
	for i, control := range controls[:2] {
		if control.Calls != 1 {
			t.Errorf("cluster %d was terminated %d times, want once", i, control.Calls)
		}
	}
}
