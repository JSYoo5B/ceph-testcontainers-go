package fault

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// ZoneLease owns a snapshot of one zone fault. Keep membership and attachments
// stable until Restore. Always restore a non-nil lease, even after an error.
type ZoneLease struct {
	// monitors restarts killed MONs, which must regain their monmap addresses.
	monitors  []func(context.Context) error
	undo      []func(context.Context) error
	processes []*zoneProcess
}

// Restore retries all outstanding effects, including uncertain applications.
// After a crash it starts no other daemon until every killed MON is
// recovered, because Docker could give that daemon a MON's address.
// Repeated calls are safe. Wait separately for Ceph convergence.
//
//purpose:condition,lifetime
func (l *ZoneLease) Restore(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if err := undoAll(ctx, l.monitors); err != nil {
		return err
	}
	return undoAll(ctx, l.undo)
}

// undoAll runs every undo in reverse order and goes on after an error.
func undoAll(ctx context.Context, undo []func(context.Context) error) error {
	var errs []error
	for _, restore := range slices.Backward(undo) {
		errs = append(errs, restore(ctx))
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
	return affectZone(ctx, Site{c}, zone, false, false)
}

// CrashZone sends SIGKILL to running resident daemons without removing
// membership. Restore restarts the original containers and enrolls their
// new network namespaces. A MON must regain its recorded bridge address.
// If another endpoint holds it, release that endpoint and retry Restore.
// The other daemons stay stopped until every killed MON is recovered.
// Restore any returned lease even on error.
//
//purpose:condition
func CrashZone(ctx context.Context, c *ceph.Container, zone string) (*ZoneLease, error) {
	return affectZone(ctx, Site{c}, zone, true, false)
}

// Lock overlapping sites in bridge order, independent of selection order.
// Site validation has already established distinct bridge names.
func withProcessLocks(ctx context.Context, clusters Site, fn func() error) error {
	if len(clusters) == 0 {
		return fn()
	}
	return faulthook.WithTopology(ctx, clusters[0], func() error {
		return withProcessLocks(ctx, clusters[1:], fn)
	})
}

type processReservation struct {
	effect *zoneProcess
	token  faulthook.Token
}

func affectZone(ctx context.Context, clusters Site, zone string, crash, site bool) (*ZoneLease, error) {
	if err := requireCluster(clusters[0], "zone process fault"); err != nil {
		return nil, err
	}
	locks := slices.Clone(clusters)
	slices.SortFunc(locks, func(a, b *ceph.Container) int {
		left, _ := ceph.FactsOf(a)
		right, _ := ceph.FactsOf(b)
		return strings.Compare(left.NetworkName, right.NetworkName)
	})
	var lease *ZoneLease
	err := withProcessLocks(ctx, locks, func() error {
		var err error
		lease, err = applyProcesses(ctx, connectProcesses, clusters, zone, crash, site)
		return err
	})
	return lease, err
}

// processConnector opens the Docker client of one apply or restore.
type processConnector func(context.Context) (*testcontainers.DockerClient, error)

func connectProcesses(ctx context.Context) (*testcontainers.DockerClient, error) {
	return testcontainers.NewDockerClientWithOpts(ctx)
}

// applyProcesses holds all selected topology locks through admission and
// dispatch. Only the Docker engine behind connect is replaceable in unit tests.
//
//testdouble:dependency-port
func applyProcesses(ctx context.Context, connect processConnector, clusters Site, zone string, crash, site bool) (*ZoneLease, error) {
	docker, err := connect(ctx)
	if err != nil {
		return nil, faulthook.ClassifyDocker(ctx, err)
	}
	defer func() { _ = docker.Close() }()
	var pending []processReservation
	// Cancel only unsent operations, preserving any replaced handle.
	defer func() {
		for _, r := range pending {
			_, _ = faulthook.Settle(r.effect.cluster, r.token, faulthook.Held{})
		}
	}()
	for _, c := range clusters {
		_, _, targets, err := faulthook.ZoneTargets(ctx, c, zone, site, false)
		if err != nil {
			return nil, err
		}
		before := len(pending)
		for _, ctr := range targets {
			id := ctr.GetContainerID()
			info, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
			if err != nil {
				return nil, faulthook.ClassifyDocker(ctx, err)
			}
			state := info.Container.State
			if state == nil || state.Restarting || info.Container.ID != id {
				return nil, nshelper.InvalidRequest("unstable zone daemon %s", id)
			}
			if !state.Running || state.Paused {
				if site {
					return nil, nshelper.InvalidRequest("site daemon %s is already stopped or paused", id)
				}
				continue
			}
			effect := &zoneProcess{connect: connect, cluster: c, ctr: ctr, id: id, start: state.StartedAt, crash: crash}
			if crash {
				effect.pin, err = faulthook.CheckZoneCrash(ctx, c, id)
				if err != nil {
					return nil, err
				}
			}
			token, _, err := faulthook.Reserve(ctx, c, faulthook.ContainerPause, id)
			if err != nil {
				return nil, err
			}
			pending = append(pending, processReservation{effect, token})
		}
		if len(pending) == before {
			return nil, nshelper.InvalidRequest("zone %q has no running daemons", zone)
		}
	}
	lease := &ZoneLease{}
	for len(pending) > 0 {
		r := pending[0]
		pending = pending[1:]
		effect := r.effect
		if site {
			lease.processes = append(lease.processes, effect)
		}
		if effect.pin != nil {
			lease.monitors = append(lease.monitors, effect.restore)
		} else {
			lease.undo = append(lease.undo, effect.restore)
		}
		if crash {
			_, err = docker.ContainerKill(ctx, effect.id, mobycl.ContainerKillOptions{Signal: "KILL"})
		} else {
			_, err = docker.ContainerPause(ctx, effect.id, mobycl.ContainerPauseOptions{})
		}
		_, settleErr := faulthook.Settle(effect.cluster, r.token, faulthook.Held{Handle: effect, Undo: effect.terminate, Complete: effect.complete})
		if err != nil || settleErr != nil {
			return lease, errors.Join(servicehook.ClassifyExec(ctx, err), settleErr)
		}
	}
	return lease, nil
}

type zoneProcess struct {
	mu            sync.Mutex
	connect       processConnector
	cluster       *ceph.Container
	ctr           testcontainers.Container
	id, start     string
	crash, done   bool
	awaitingStart bool
	pin           func(ctx context.Context, verify bool) error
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
	docker, err := p.connect(ctx)
	if err != nil {
		return faulthook.ClassifyDocker(ctx, err)
	}
	defer func() { _ = docker.Close() }()
	return p.restoreWithDocker(ctx, docker)
}

func (p *zoneProcess) restoreWithDocker(ctx context.Context, docker *testcontainers.DockerClient) error {
	info, err := docker.ContainerInspect(ctx, p.id, mobycl.ContainerInspectOptions{})
	if err != nil {
		if faulthook.OnlyMissingHostResource(err) {
			p.done = true
			return nil
		}
		return servicehook.ClassifyExec(ctx, err)
	}
	state := info.Container.State
	if state == nil || info.Container.ID != p.id || p.ctr.GetContainerID() != p.id {
		return nshelper.InvalidRequest("lost zone daemon identity %s", p.id)
	}
	if p.crash {
		if p.awaitingStart {
			p.start, p.awaitingStart = state.StartedAt, false
		}
		if !state.Running {
			if state.StartedAt != p.start {
				return nshelper.InvalidRequest("zone daemon %s stopped after another start", p.id)
			}
			if p.pin != nil {
				if err := p.pin(ctx, false); err != nil {
					return err
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			// Docker may commit the start even if its reply is lost. Record
			// the attempt before dispatch so the next successful inspection
			// captures the generation before verification or enrollment.
			p.awaitingStart = true
			if _, err = docker.ContainerStart(ctx, p.id, mobycl.ContainerStartOptions{}); err != nil {
				return servicehook.ClassifyExec(ctx, err)
			}
			current, err := docker.ContainerInspect(ctx, p.id, mobycl.ContainerInspectOptions{})
			if err != nil {
				return servicehook.ClassifyExec(ctx, err)
			}
			if current.Container.ID != p.id || current.Container.State == nil {
				return fmt.Errorf("lost zone daemon identity %s after start", p.id)
			}
			p.start, p.awaitingStart = current.Container.State.StartedAt, false
			if !current.Container.State.Running {
				return fmt.Errorf("zone daemon %s stopped during recovery", p.id)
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
		err = servicehook.ClassifyExec(ctx, err)
	}
	p.done = err == nil
	return err
}
