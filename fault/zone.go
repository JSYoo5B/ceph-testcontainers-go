package fault

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// ZoneLease owns a snapshot of one zone fault. Keep membership and attachments
// stable until Restore. Always restore a non-nil lease, even after an error.
type ZoneLease struct {
	undo      []func(context.Context) error
	processes []*zoneProcess
}

// Restore retries all outstanding effects, including uncertain applications.
// Repeated calls are safe. Wait separately for Ceph convergence.
//
//purpose:condition,lifetime
func (l *ZoneLease) Restore(ctx context.Context) error {
	var errs []error
	if l != nil {
		for i := len(l.undo) - 1; i >= 0; i-- {
			errs = append(errs, l.undo[i](ctx))
		}
	}
	return errors.Join(errs...)
}

// IsolateZone cuts both directions on every regional plane, including
// enrolled clients. Other zones retain their mutual connectivity. The
// configured helper must support netem and each target plane must fit
// MaxNetworkPeers. Restore any returned lease even on error.
//
//purpose:condition
func IsolateZone(ctx context.Context, c *ceph.Container, zone string) (*ZoneLease, error) {
	if err := requireCluster(c, "zone isolation"); err != nil {
		return nil, err
	}
	var layout ceph.ZoneLayout
	var image string
	err := faulthook.WithTopology(ctx, c, func() error {
		var err error
		layout, image, _, err = faulthook.ZoneTargets(ctx, c, zone, false, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	var target ceph.Zone
	for _, z := range layout.Zones {
		if z.Name == zone {
			target = z
		}
	}
	if len(target.Members) == 0 || len(target.Members) > MaxNetworkPeers {
		return nil, nshelper.InvalidRequest("zone %q has no members or exceeds the peer limit", zone)
	}
	var lease *ZoneLease
	for _, plane := range []ceph.NetworkPlane{ceph.PublicNetworkPlane, ceph.ClusterNetworkPlane} {
		var peers []NetworkPeer
		for _, m := range target.Members {
			addr := m.PublicAddress
			if plane == ceph.ClusterNetworkPlane {
				addr = m.ClusterAddress
			}
			if addr.IsValid() {
				peers = append(peers, NetworkPeer{Addr: addr})
			}
		}
		if len(peers) == 0 {
			continue
		}
		for _, z := range layout.Zones {
			profile := NetworkProfile{HelperImage: image, Plane: plane, Loss: 100}
			if z.Name != zone {
				profile.Peers = peers
			}
			part, err := ApplyZoneProfile(ctx, c, z.Name, profile)
			if part != nil {
				if lease == nil {
					lease = &ZoneLease{}
				}
				lease.undo = append(lease.undo, part.Restore)
			}
			if err != nil {
				return lease, err
			}
		}
	}
	// A client can enroll between individual router reservations. Do not
	// report a complete cut when the destination set changed underneath us.
	err = faulthook.WithTopology(ctx, c, func() error {
		current, _, _, err := faulthook.ZoneTargets(ctx, c, zone, false, false)
		if err != nil {
			return err
		}
		for _, z := range current.Zones {
			if z.Name == zone && !slices.Equal(z.Members, target.Members) {
				return nshelper.InvalidRequest("membership of zone %q changed during isolation", zone)
			}
		}
		return nil
	})
	return lease, err
}

// PauseZone freezes running resident daemons, including a MON sharing
// the CLI. Clients, helpers and previously paused or stopped daemons stay
// untouched. Restore any returned lease even on error.
//
//purpose:condition
func PauseZone(ctx context.Context, c *ceph.Container, zone string) (*ZoneLease, error) {
	return affectZone(ctx, c, zone, false, false)
}

// CrashZone sends SIGKILL to running resident daemons without removing
// membership. Restore restarts the original containers and enrolls their
// new network namespaces. A MON must regain its recorded bridge address.
// If another endpoint holds it, release that endpoint and retry Restore.
// Restore any returned lease even on error.
//
//purpose:condition
func CrashZone(ctx context.Context, c *ceph.Container, zone string) (*ZoneLease, error) {
	return affectZone(ctx, c, zone, true, false)
}

func affectZone(ctx context.Context, c *ceph.Container, zone string, crash, site bool) (*ZoneLease, error) {
	if err := requireCluster(c, "zone process fault"); err != nil {
		return nil, err
	}
	var lease *ZoneLease
	err := faulthook.WithTopology(ctx, c, func() error {
		_, _, targets, err := faulthook.ZoneTargets(ctx, c, zone, site, false)
		if err != nil {
			return err
		}
		docker, err := testcontainers.NewDockerClientWithOpts(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = docker.Close() }()
		for _, ctr := range targets {
			id := ctr.GetContainerID()
			info, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
			if err != nil {
				return err
			}
			state := info.Container.State
			if state == nil || state.Restarting || info.Container.ID != id {
				return nshelper.InvalidRequest("unstable zone daemon %s", id)
			}
			if site && (!state.Running || state.Paused) {
				return nshelper.InvalidRequest("site daemon %s is already stopped or paused", id)
			}
			if !state.Running || state.Paused {
				continue
			}
			var pin func(ctx context.Context, verify bool) error
			if crash {
				pin, err = faulthook.CheckZoneCrash(ctx, c, id)
				if err != nil {
					return err
				}
			}
			token, _, err := faulthook.Reserve(ctx, c, faulthook.ContainerPause, id)
			if err != nil {
				return err
			}
			effect := &zoneProcess{cluster: c, ctr: ctr, id: id, start: state.StartedAt, crash: crash, pin: pin}
			if lease == nil {
				lease = &ZoneLease{}
			}
			if site {
				lease.processes = append(lease.processes, effect)
			}
			lease.undo = append(lease.undo, effect.restore)
			if crash {
				_, err = docker.ContainerKill(ctx, id, mobycl.ContainerKillOptions{Signal: "KILL"})
			} else {
				_, err = docker.ContainerPause(ctx, id, mobycl.ContainerPauseOptions{})
			}
			_, settleErr := faulthook.Settle(c, token, faulthook.Held{Handle: effect, Undo: effect.terminate, Complete: effect.complete})
			if err != nil || settleErr != nil {
				return errors.Join(err, settleErr)
			}
		}
		if lease == nil {
			return nshelper.InvalidRequest("zone %q has no running daemons", zone)
		}
		return nil
	})
	return lease, err
}

type zoneProcess struct {
	mu          sync.Mutex
	cluster     *ceph.Container
	ctr         testcontainers.Container
	id, start   string
	crash, done bool
	pin         func(ctx context.Context, verify bool) error
}

func (p *zoneProcess) complete(ctx context.Context) (bool, error) {
	if err := lockMutex(ctx, &p.mu); err != nil {
		return false, err
	}
	defer p.mu.Unlock()
	return p.done, nil
}

func (p *zoneProcess) terminate(ctx context.Context) error {
	if !p.crash {
		return p.restore(ctx)
	}
	// Teardown will remove the stopped daemon and its route agent.
	if err := lockMutex(ctx, &p.mu); err != nil {
		return err
	}
	defer p.mu.Unlock()
	p.done = true
	return nil
}

func (p *zoneProcess) restore(ctx context.Context) error {
	if err := lockMutex(ctx, &p.mu); err != nil {
		return err
	}
	defer p.mu.Unlock()
	if p.done {
		return nil
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = docker.Close() }()
	info, err := docker.ContainerInspect(ctx, p.id, mobycl.ContainerInspectOptions{})
	if err != nil {
		if faulthook.OnlyMissingHostResource(err) {
			p.done = true
			return nil
		}
		return err
	}
	state := info.Container.State
	if state == nil || info.Container.ID != p.id || p.ctr.GetContainerID() != p.id {
		return fmt.Errorf("lost zone daemon identity %s", p.id)
	}
	if p.crash {
		if !state.Running {
			if state.StartedAt != p.start {
				return fmt.Errorf("zone daemon %s stopped after another start", p.id)
			}
			if p.pin != nil {
				if err := p.pin(ctx, false); err != nil {
					return err
				}
			}
			if _, err = docker.ContainerStart(ctx, p.id, mobycl.ContainerStartOptions{}); err != nil {
				return err
			}
		}
		if p.pin != nil {
			if err := p.pin(ctx, true); err != nil {
				return err
			}
		}
		err = faulthook.EnrollZone(ctx, p.cluster, p.ctr)
	} else if state.Paused && state.StartedAt == p.start {
		_, err = docker.ContainerUnpause(ctx, p.id, mobycl.ContainerUnpauseOptions{})
	}
	p.done = err == nil
	return err
}
