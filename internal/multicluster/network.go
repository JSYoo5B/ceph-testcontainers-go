package multicluster

import (
	"context"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"

	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/testcontainers/testcontainers-go"
)

// InterruptOwnedPeerLink disconnects ctr from network and records the restore
// in owned, so cleanup reconnects it even if the caller does not.
func InterruptOwnedPeerLink(ctx context.Context, owned *Resources, ctr testcontainers.Container, network string, clusters ...*ceph.Container) (*fault.NetworkInterruption, error) {
	if len(clusters) == 2 {
		ctr = peerEndpoint{ctr, clusters[0], clusters[1]}
	}
	link, err := fault.InterruptLink(ctx, ctr, network)
	if link != nil {
		owned.AddCleanup("restore interrupted peer network", link.Restore)
	}
	return link, err
}

type peerEndpoint struct {
	testcontainers.Container
	home, peer *ceph.Container
}

func (e peerEndpoint) PeerEnrollment(ctx context.Context, attach bool) error {
	return servicehook.ManagerPeer(ctx, e.home, e.peer, e.GetContainerID(), attach)
}
