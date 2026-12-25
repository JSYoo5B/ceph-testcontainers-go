//go:build (all || (integration && multicluster)) && (!ci || (ci_recovery && !ci_batch))

package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// Uses the original-process evidence helpers with independent fresh pairs.
func TestMultiClusterCephFSOriginalProcessQuiescenceRecovery(t *testing.T) {
	for _, network := range harness.NetworkModes(t, "bridge", "host") {
		host, mode := network.Host, network.Name
		t.Run(mode, func(t *testing.T) {
			for _, kind := range []string{"peer", "directory"} {
				t.Run(kind, func(t *testing.T) { testCephFSOriginalProcessQuiescenceRecovery(t, host, kind) })
			}
		})
	}
}
