package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestHostNetworkMultiClusterCephFSManagerTopology(t *testing.T) {
	testgate.Docker(t)
	testCephFSManagerTopology(t, true)
}
