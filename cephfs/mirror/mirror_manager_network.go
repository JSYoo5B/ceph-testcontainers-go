package mirror

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// AttachManagers reconciles peer-network access for every currently owned source
// MGR candidate, including standbys and stopped candidates. Call it after
// AddManager when the new candidate needs peer access before a later failover.
// RebootstrapPeer also calls it before importing a peer token. Host-network
// fixtures already share the namespace and require no Docker attachments.
// Existing attachments supplied by the caller remain caller-owned.
//
//purpose:condition
func (mirror *Container) AttachManagers(ctx context.Context) error {
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	return mirror.attachManagers(ctx)
}

// Called under mirror.mu; Terminate uses the same lock so the Docker client
// cannot close while a topology reconciliation is using it.
func (mirror *Container) attachManagers(ctx context.Context) error {
	if mirror.pair.source == nil || mirror.pair.destination == nil {
		return servicehook.Invalid(errors.New("CephFS mirror is not initialized"))
	}
	sourceFacts, err := ceph.FactsOf(mirror.pair.source)
	if err != nil {
		return err
	}
	destinationFacts, err := ceph.FactsOf(mirror.pair.destination)
	if err != nil {
		return err
	}
	ids, err := cephFSManagerCandidates(ctx, mirror.pair.source)
	if err != nil {
		return err
	}
	if sourceFacts.UsesHostNetwork {
		return nil
	}
	if mirror.managerNetworking == nil {
		docker, err := testcontainers.NewDockerClientWithOpts(ctx)
		if err != nil {
			return fmt.Errorf("create Docker client for CephFS manager networking: %w", faulthook.ClassifyDocker(ctx, err))
		}
		mirror.managerNetworking = &cephFSManagerNetworking{
			docker: docker, network: destinationFacts.NetworkName, owned: make(map[string]bool),
		}
		mirror.owned.AddCleanup("disconnect CephFS managers and close Docker client", mirror.managerNetworking.cleanup)
	}
	n := mirror.managerNetworking
	n.home, n.peer = mirror.pair.source, mirror.pair.destination
	if err := n.attach(ctx, ids); err != nil {
		return err
	}
	for _, id := range ids {
		if n.owned[id] {
			if err := servicehook.ManagerPeer(ctx, n.home, n.peer, id, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func cephFSManagerCandidates(ctx context.Context, cluster *ceph.Container) ([]string, error) {
	if cluster == nil {
		return nil, errors.New("source Ceph manager is unavailable")
	}
	// Enabling a Python MGR module can restart the active manager's module
	// runtime and temporarily clear mgrmap.available. Topology construction
	// needs the recovered owned active, rather than a single transient map.
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	return waitForCephFSManagerCandidates(waitCtx, 500*time.Millisecond, func(observeCtx context.Context) (ceph.ManagerStatus, []*ceph.ManagerContainer, error) {
		managers, err := cluster.Managers(observeCtx)
		if err != nil {
			return ceph.ManagerStatus{}, nil, err
		}
		observer, err := ceph.Observe(cluster)
		if err != nil {
			return ceph.ManagerStatus{}, nil, err
		}
		status, err := observer.ManagerStatus(observeCtx)
		return status, managers, err
	})
}

func waitForCephFSManagerCandidates(ctx context.Context, interval time.Duration, observe func(context.Context) (ceph.ManagerStatus, []*ceph.ManagerContainer, error)) ([]string, error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	lastErr := errors.New("manager map has not been observed")
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("wait for a running owned active source Ceph manager (last observation: %w): %w", multicluster.EndedCause{Ended: err, Err: lastErr}, err)
		}
		status, managers, err := observe(ctx)
		if err != nil {
			lastErr = multicluster.RetainWaitQueryCause(ctx, lastErr, fmt.Errorf("inspect source Ceph manager map: %w", err))
		} else {
			ids, err := selectCephFSManagerCandidates(status, managers)
			if err == nil {
				if canceled := ctx.Err(); canceled != nil {
					return nil, fmt.Errorf("wait for a running owned active source Ceph manager (last observation: available=%t active=%q gid=%d): %w", status.Available, status.ActiveName, status.ActiveGID, canceled)
				}
				return ids, nil
			}
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for a running owned active source Ceph manager (last observation: %w): %w", multicluster.EndedCause{Ended: ctx.Err(), Err: lastErr}, ctx.Err())
		case <-ticker.C:
		}
	}
}

func selectCephFSManagerCandidates(status ceph.ManagerStatus, managers []*ceph.ManagerContainer) ([]string, error) {
	if !status.Available || status.ActiveName == "" {
		return nil, fmt.Errorf("source Ceph manager is unavailable: available=%t active=%q gid=%d", status.Available, status.ActiveName, status.ActiveGID)
	}
	ids := make([]string, 0, len(managers))
	activeOwned := false
	for _, manager := range managers {
		if manager == nil || manager.Container == nil || manager.GetContainerID() == "" {
			continue
		}
		ids = append(ids, manager.GetContainerID())
		if manager.DaemonName == status.ActiveName && manager.IsRunning() {
			activeOwned = true
		}
	}
	if !activeOwned {
		return nil, fmt.Errorf("active source Ceph manager %q gid=%d is not a running owned candidate", status.ActiveName, status.ActiveGID)
	}
	return ids, nil
}

type cephFSManagerDocker interface {
	ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error)
	NetworkConnect(context.Context, string, mobycl.NetworkConnectOptions) (mobycl.NetworkConnectResult, error)
	NetworkDisconnect(context.Context, string, mobycl.NetworkDisconnectOptions) (mobycl.NetworkDisconnectResult, error)
	Close() error
}

// One Docker client survives partial connect/disconnect failures so cleanup can
// be retried. Only an attachment observed absent before our connect is owned.
type cephFSManagerNetworking struct {
	home, peer *ceph.Container
	docker     cephFSManagerDocker
	network    string
	owned      map[string]bool
	closed     bool
}

func (networking *cephFSManagerNetworking) attached(ctx context.Context, id string) (bool, error) {
	inspection, err := networking.docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
	if err != nil {
		return false, faulthook.ClassifyDocker(ctx, err)
	}
	if inspection.Container.NetworkSettings == nil {
		return false, errors.New("source CephFS manager has no Docker network settings")
	}
	_, attached := inspection.Container.NetworkSettings.Networks[networking.network]
	return attached, nil
}

func (networking *cephFSManagerNetworking) attach(ctx context.Context, ids []string) error {
	if networking.closed {
		return errors.New("CephFS manager networking has been closed")
	}
	for _, id := range ids {
		attached, err := networking.attached(ctx, id)
		if err != nil {
			return fmt.Errorf("inspect source CephFS manager %s: %w", id, err)
		}
		if attached {
			continue
		}
		// Exec/transport failure cannot establish that Docker did not connect
		// the endpoint. Retain this previously absent attachment for cleanup.
		networking.owned[id] = true
		if _, err := networking.docker.NetworkConnect(ctx, networking.network, mobycl.NetworkConnectOptions{Container: id}); err != nil {
			return fmt.Errorf("connect source CephFS manager %s to destination network: %w", id, servicehook.ClassifyExec(ctx, err))
		}
	}
	return nil
}

func (networking *cephFSManagerNetworking) cleanup(ctx context.Context) error {
	if networking.closed {
		return nil
	}
	ids := make([]string, 0, len(networking.owned))
	for id := range networking.owned {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var errs []error
	for _, id := range ids {
		if networking.peer != nil {
			if err := servicehook.ManagerPeer(ctx, networking.home, networking.peer, id, false); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		attached, err := networking.attached(ctx, id)
		if err != nil {
			if multicluster.IgnoreMissing(err) == nil {
				delete(networking.owned, id)
			} else {
				errs = append(errs, fmt.Errorf("inspect source CephFS manager %s during cleanup: %w", id, err))
			}
			continue
		}
		if attached {
			if _, err := networking.docker.NetworkDisconnect(ctx, networking.network, mobycl.NetworkDisconnectOptions{Container: id}); multicluster.IgnoreMissing(err) != nil {
				errs = append(errs, fmt.Errorf("disconnect source CephFS manager %s: %w", id, servicehook.ClassifyExec(ctx, err)))
				continue
			}
		}
		delete(networking.owned, id)
	}
	if len(errs) != 0 {
		return errors.Join(errs...)
	}
	if err := networking.docker.Close(); err != nil {
		return fmt.Errorf("close CephFS manager Docker client: %w", err)
	}
	networking.closed = true
	return nil
}
