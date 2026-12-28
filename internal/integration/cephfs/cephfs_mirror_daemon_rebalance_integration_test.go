package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// This variant keeps native dead-owner failover unchanged, but requests an
// explicit fixture rebalance after expanding the surviving set with AddDaemon.
func TestMultiClusterCephFSMirrorDaemonRebalanceTopology(t *testing.T) {
	testgate.Docker(t)
	harness.RunCephFSMirrorDaemonTopology(t, false, true)
}
