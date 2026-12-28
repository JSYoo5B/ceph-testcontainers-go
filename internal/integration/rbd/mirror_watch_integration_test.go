package rbd_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The receiver and image watches observe the baseline replayer's stop, the
// survivor's replay, a change of elected leader, and the same container's restart, while
// the destination data independently proves the replay that followed.
func TestMultiClusterRBDMirrorWatch(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		if !t.Run(network, func(t *testing.T) { testRBDMirrorWatch(t, host) }) {
			return // A failed fixture must not start the next network.
		}
	}
}
