package multicluster

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

// A link with only one of its clusters is refused before Docker is asked for
// anything and leaves nothing to clean up.
func TestInterruptOwnedPeerLinkRefusesOneCluster(t *testing.T) {
	cluster := &ceph.Container{}
	for name, pair := range map[string][2]*ceph.Container{"no peer": {cluster, nil}, "no home": {nil, cluster}} {
		t.Run(name, func(t *testing.T) {
			var owned Resources
			ctr := &clustertest.NativeCallCounter{}
			link, err := InterruptOwnedPeerLink(t.Context(), &owned, ctr, "peer-network", pair[0], pair[1])
			if link != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("InterruptOwnedPeerLink = %v, %v", link, err)
			}
			if owned.Len() != 0 {
				t.Fatalf("a refused interruption recorded %d cleanups", owned.Len())
			}
		})
	}
}
