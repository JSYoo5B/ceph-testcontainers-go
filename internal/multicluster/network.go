package multicluster

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// InterruptOwnedPeerLink disconnects ctr from network and records the restore
// in owned, so cleanup reconnects it even if the caller does not. home is the
// cluster that owns ctr and peer the cluster that ctr reaches over network;
// the interruption withdraws ctr from the zone boundary of peer and the restore
// enrolls it again. Both are nil for a link that is not enrolled in a zone
// boundary. Only one of them is an invalid request, refused before the
// disconnect.
func InterruptOwnedPeerLink(ctx context.Context, owned *Resources, ctr testcontainers.Container, network string, home, peer *ceph.Container) (*fault.NetworkInterruption, error) {
	if (home == nil) != (peer == nil) {
		return nil, invalid(errors.New("a peer link needs both its home and its peer cluster, or neither"))
	}
	if home != nil {
		ctr = peerEndpoint{ctr, home, peer}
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
