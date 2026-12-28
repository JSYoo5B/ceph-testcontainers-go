package rbd_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkRBDMirrorDaemonTopology(t *testing.T) {
	testgate.Docker(t)
	testMultiClusterRBDMirrorDaemonTopology(t, ceph.WithHostNetwork())
}
