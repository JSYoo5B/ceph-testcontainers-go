package ceph

import (
	"context"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
)

// Keep the process roster on the home cluster. The opposite boundary owns
// only routes for the daemon's second interface.
type replicationResidents struct {
	sync.Mutex
	daemons map[string]testcontainers.Container
	mirrors map[string]*Container
	peers   map[string]map[*zoneBoundary]bool
}

func residents(c *Container) *replicationResidents {
	return (serviceHooks{}).Extension(c, "replication", func() any {
		return &replicationResidents{mirrors: make(map[string]*Container), daemons: make(map[string]testcontainers.Container), peers: make(map[string]map[*zoneBoundary]bool)}
	}).(*replicationResidents)
}

func (serviceHooks) Replication(home, peer *Container, daemon bool) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		if home.boundary != nil && req.Labels[zoneLabel] == "" {
			if err := testcontainers.WithLabels(map[string]string{zoneLabel: home.settings.zones.quorum})(req); err != nil {
				return err
			}
		}
		if peer == nil {
			return nil
		}
		start := func(ctx context.Context, ctr testcontainers.Container) error {
			if daemon {
				r := residents(home)
				if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
					return err
				}
				r.daemons[ctr.GetContainerID()] = ctr
				r.mirrors[ctr.GetContainerID()] = peer
				r.Unlock()
			}
			return (serviceHooks{}).ManagerPeer(ctx, home, peer, ctr.GetContainerID(), true)
		}
		stop := func(ctx context.Context, ctr testcontainers.Container) error {
			return (serviceHooks{}).ManagerPeer(ctx, home, peer, ctr.GetContainerID(), false)
		}
		remove := func(ctx context.Context, ctr testcontainers.Container) error {
			if err := stop(ctx, ctr); err != nil {
				return err
			}
			if daemon {
				r := residents(home)
				if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
					return err
				}
				delete(r.daemons, ctr.GetContainerID())
				delete(r.mirrors, ctr.GetContainerID())
				r.Unlock()
			}
			return nil
		}
		return testcontainers.WithAdditionalLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{start}, PreStops: []testcontainers.ContainerHook{stop}, PreTerminates: []testcontainers.ContainerHook{remove},
		})(req)
	}
}

func (serviceHooks) ManagerPeer(ctx context.Context, home, peer *Container, id string, attach bool) error {
	b := peer.boundary
	if b == nil {
		return nil
	}
	r := residents(home)
	if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
		return err
	}
	defer r.Unlock()
	if attach {
		if r.peers[id] == nil {
			r.peers[id] = make(map[*zoneBoundary]bool)
		}
		r.peers[id][b] = true
		return b.enrollID(ctx, id, true)
	}
	if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
		return err
	}
	defer b.mu.Unlock()
	if !b.closed {
		if err := b.retireNamespacesLocked(ctx); err != nil {
			return err
		}
		if err := b.dropMember(ctx, id); err != nil {
			return err
		}
	}
	delete(r.peers[id], b)
	if len(r.peers[id]) == 0 {
		delete(r.peers, id)
	}
	return nil
}

func (faultHooks) MirrorPeer(home, peer *Container, id string) bool {
	r := residents(home)
	r.Lock()
	defer r.Unlock()
	return r.mirrors[id] == peer
}

// A source MGR can acquire peer bridges after creation, even without
// zones at home. Keep those attachments across stops until detach or removal.
func managerPeerHooks(home *Container) testcontainers.CustomizeRequestOption {
	r := residents(home)
	start := func(ctx context.Context, ctr testcontainers.Container) error {
		if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
			return err
		}
		defer r.Unlock()
		id := ctr.GetContainerID()
		for b := range r.peers[id] {
			if err := b.enrollID(ctx, id, true); err != nil {
				return err
			}
		}
		return nil
	}
	withdraw := func(remove bool) testcontainers.ContainerHook {
		return func(ctx context.Context, ctr testcontainers.Container) error {
			if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
				return err
			}
			defer r.Unlock()
			id := ctr.GetContainerID()
			for b := range r.peers[id] {
				b.withdraw(ctx, ctr)
			}
			if remove {
				delete(r.peers, id)
			}
			return nil
		}
	}
	return testcontainers.WithAdditionalLifecycleHooks(testcontainers.ContainerLifecycleHooks{
		PostStarts:    []testcontainers.ContainerHook{start},
		PreStops:      []testcontainers.ContainerHook{withdraw(false)},
		PreTerminates: []testcontainers.ContainerHook{withdraw(true)},
	})
}
