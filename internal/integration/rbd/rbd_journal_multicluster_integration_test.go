package rbd_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

// TestMultiClusterRBDJournalMirrorFailback uses native librbd writes and fresh
// reads. It never creates mirror snapshots: journal replay carries changes,
// including a receiver restart and planned primary ownership A -> B -> A.
func TestMultiClusterRBDJournalMirrorFailback(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			var opts []testcontainers.ContainerCustomizer
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			runMultiClusterRBDJournalMirrorFailback(t, opts...)
		})
	}
}
