package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkCephFSMirrorDaemonRebalanceTopology(t *testing.T) {
	testgate.Docker(t)
	harness.RunCephFSMirrorDaemonTopology(t, true, true)
}
