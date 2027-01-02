package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkMultiClusterRBDMirrorDaemonTopology(t *testing.T) {
	testgate.Docker(t)
	testMultiClusterRBDMirrorDaemonTopology(t, ceph.WithHostNetwork())
}
