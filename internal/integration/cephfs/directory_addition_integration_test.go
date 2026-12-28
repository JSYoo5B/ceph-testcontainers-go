package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Two independent pairs cover directory addition with zero remaining owned
// daemons after the one initial daemon proved replication and was explicitly
// removed, actual applied response loss, separate unapplied dispatch loss, and
// real client I/O. Construction with no initial daemon is covered by the
// CephFS case of TestMultiClusterNoInitialMirrorDaemons.
func TestMultiClusterCephFSDirectoryAdditionIntent(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, mode := mode.Host, mode.Name
		t.Run(mode, func(t *testing.T) { runCephFSDirectoryAdditionIntent(t, host) })
	}
}
