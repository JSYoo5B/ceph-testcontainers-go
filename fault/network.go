package fault

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	dockernetwork "github.com/moby/moby/api/types/network"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

type networkLinkClient interface {
	ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error)
	NetworkDisconnect(context.Context, string, mobycl.NetworkDisconnectOptions) (mobycl.NetworkDisconnectResult, error)
	NetworkConnect(context.Context, string, mobycl.NetworkConnectOptions) (mobycl.NetworkConnectResult, error)
	Close() error
}

// NetworkInterruption owns one disconnected Docker endpoint. Restore reconnects
// its original addresses and aliases without restarting the container or Ceph
// daemon. It is an endpoint-to-network interruption, not a pairwise packet filter.
// A non-nil handle returned with an error must be restored: transport failure
// cannot prove that Docker did not disconnect it. Restore is retryable.
type NetworkInterruption struct {
	// ContainerID and NetworkName describe the interrupted endpoint.
	// Restore uses the target recorded when the interruption was applied.
	ContainerID, NetworkName string
	id, network              string
	OriginalAddress          netip.Addr
	mu                       sync.Mutex
	docker                   networkLinkClient
	endpoint                 *dockernetwork.EndpointSettings
	complete                 bool
	enrollment               func(context.Context, bool) error
}

// InterruptNetwork disconnects a container from one of this cluster's bridges.
// The container may be an owned daemon or a caller-owned WithClient container.
// With a single bridge, both planes select that same endpoint. Host mode is
// rejected because Docker cannot disconnect a host-network endpoint. It cuts
// the whole endpoint, not the traffic to selected peers; use
// ApplyNetworkProfile with a Loss of 100 and Peers for that.
// The fixture retains the handle and attempts restoration during Terminate.
// Restore explicitly before destroying caller-owned containers or the cluster.
//
// After Restore, stop and start a zoned member to enroll its new endpoint
// in the zone boundary again.
//
// An interrupted MON stays detached when it is stopped and started: its
// Start refuses with ceph.ErrInvalidRequest until Restore has reattached the
// endpoint, because the MON can bind only its monmap address. A cut cluster
// endpoint can end an OSD process: with three or more OSDs on separate CRUSH
// hosts its peers report the failed heartbeats, the MON marks it down after
// osd_heartbeat_grace (20 s), and the OSD exits when it cannot rebind its
// cluster messenger ("rebind cluster_messenger failed"). Restore does not
// restart it; call Start on its handle afterwards. With two OSDs one
// reporter is not enough (mon_osd_min_down_reporters is 2) and the OSD stays
// up.
//
// An overlap with an incomplete fault returns its earlier handle and an
// error matching ErrPreviousFault. Only the original owner should undo it.
//
//purpose:condition
func InterruptNetwork(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, plane ceph.NetworkPlane) (link *NetworkInterruption, err error) {
	return interruptNetwork(ctx, c, ctr, plane, connectLinkClient)
}

// interruptNetwork is InterruptNetwork with the connection that the endpoint
// interruption owns. Only that Docker connection is replaceable in unit tests;
// admission, locks and the fault registry use the cluster's actual
// implementation.
//
//testdouble:dependency-port
func interruptNetwork(ctx context.Context, c *ceph.Container, ctr testcontainers.Container, plane ceph.NetworkPlane, connect func(context.Context) (networkLinkClient, error)) (link *NetworkInterruption, err error) {
	if err := requireCluster(c, "network interruption"); err != nil {
		return nil, err
	}
	err = faulthook.WithTopology(ctx, c, func() error {
		facts, factsErr := ceph.FactsOf(c)
		if factsErr != nil {
			return factsErr
		}
		if faulthook.Closed(c) {
			_, terminated := faulthook.Terminated()
			return terminated
		}
		if facts.UsesHostNetwork || ctr == nil || ctr.GetContainerID() == "" {
			return nshelper.InvalidRequest("network interruption requires a live bridge cluster and an attached container")
		}
		name, err := planeBridge(facts, plane)
		if err != nil {
			return err
		}
		token, previous, reserveErr := faulthook.Reserve(ctx, c, faulthook.NetworkInterruption, name+"/"+ctr.GetContainerID())
		if reserveErr != nil {
			link, _ = previous.(*NetworkInterruption)
			return overlapError(previous, reserveErr)
		}
		var applyErr error
		link, applyErr = interruptLink(ctx, ctr, name, connect)
		held := faulthook.Held{}
		if link != nil {
			held = faulthook.Held{Network: name, Handle: link, Undo: link.Restore, Complete: link.isComplete}
		}
		_, settleErr := faulthook.Settle(c, token, held)
		return errors.Join(applyErr, settleErr)
	})
	return link, err
}

// planeBridge is the name of the bridge that carries plane. Both planes of a
// cluster with a single bridge are on that bridge.
func planeBridge(facts ceph.ClusterFacts, plane ceph.NetworkPlane) (string, error) {
	var name string
	switch plane {
	case ceph.PublicNetworkPlane:
		name = facts.NetworkName
	case ceph.ClusterNetworkPlane:
		name = facts.ClusterNetworkName
	default:
		return "", nshelper.InvalidRequest("invalid Ceph network plane")
	}
	if name == "" {
		return "", nshelper.InvalidRequest("Ceph bridge is not initialized")
	}
	return name, nil
}

// InterruptLink disconnects one existing bridge endpoint. The caller owns
// the container and the returned restoration handle; this function does not
// stop a daemon, change Ceph policies or remove the network. Fixture-specific
// helpers also register restoration with their cleanup. Host networking cannot
// be interrupted through Docker endpoint operations.
//
//purpose:condition
func InterruptLink(ctx context.Context, ctr testcontainers.Container, name string) (*NetworkInterruption, error) {
	return interruptLink(ctx, ctr, name, connectLinkClient)
}

// interruptLink is InterruptLink with connect, which opens the Docker client
// that the interruption owns until its restoration completes.
func interruptLink(ctx context.Context, ctr testcontainers.Container, name string, connect func(context.Context) (networkLinkClient, error)) (*NetworkInterruption, error) {
	if ctr == nil || ctr.GetContainerID() == "" || name == "" || name == "host" || name == "none" || name == "bridge" {
		return nil, nshelper.InvalidRequest("network interruption requires a container and a named bridge")
	}
	id := ctr.GetContainerID()
	docker, err := connect(ctx)
	if err != nil {
		return nil, faulthook.ClassifyDocker(ctx, err)
	}
	inspection, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
	if err != nil {
		return nil, errors.Join(faulthook.ClassifyDocker(ctx, err), docker.Close())
	}
	var endpoint *dockernetwork.EndpointSettings
	if inspection.Container.NetworkSettings != nil {
		endpoint = inspection.Container.NetworkSettings.Networks[name]
	}
	if endpoint == nil || !endpoint.IPAddress.IsValid() || !endpoint.IPAddress.Is4() {
		return nil, errors.Join(nshelper.InvalidRequest("container is not attached to Ceph network %s with IPv4", name), docker.Close())
	}
	link := newNetworkInterruption(docker, id, name, endpoint)
	if peer, ok := ctr.(interface {
		PeerEnrollment(context.Context, bool) error
	}); ok {
		link.enrollment = peer.PeerEnrollment
	}
	// Return ownership even after uncertain transport outcomes.
	_, err = docker.NetworkDisconnect(ctx, name, mobycl.NetworkDisconnectOptions{Container: id})
	if err != nil {
		return link, fmt.Errorf("disconnect Ceph network endpoint: %w", servicehook.ClassifyExec(ctx, err))
	}
	if link.enrollment != nil {
		return link, link.enrollment(ctx, false)
	}
	return link, nil
}

// connectLinkClient opens the Docker client that one endpoint interruption
// owns until its restoration completes.
func connectLinkClient(ctx context.Context) (networkLinkClient, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, err
	}
	return docker, nil
}

func newNetworkInterruption(docker networkLinkClient, id, network string, endpoint *dockernetwork.EndpointSettings) *NetworkInterruption {
	return &NetworkInterruption{ContainerID: id, NetworkName: network, OriginalAddress: endpoint.IPAddress,
		id: id, network: network, docker: docker, endpoint: dockerbridge.RestoreEndpoint(endpoint)}
}

func (link *NetworkInterruption) isComplete(ctx context.Context) (bool, error) {
	if err := lockMutex(ctx, &link.mu); err != nil {
		return false, err
	}
	defer link.mu.Unlock()
	return link.complete, nil
}

// Restore reattaches the original endpoint, preserving the IPv4 and, on a
// dual-stack bridge, the IPv6 address advertised by Ceph. Removed containers
// need no restoration. An externally reattached endpoint with a different
// address is refused rather than overwritten, and the handle stays
// retryable. Docker publishes the container's ports again on reattachment, so
// a port mapped to a random host port can move: resolve it again afterwards.
// A nil interruption has nothing to restore.
//
//purpose:condition,lifetime
func (link *NetworkInterruption) Restore(ctx context.Context) error {
	if link == nil {
		return nil
	}
	if err := lockMutex(ctx, &link.mu); err != nil {
		return err
	}
	defer link.mu.Unlock()
	if link.complete {
		return nil
	}
	inspection, err := link.docker.ContainerInspect(ctx, link.id, mobycl.ContainerInspectOptions{})
	if err != nil && !faulthook.OnlyMissingHostResource(err) {
		return fmt.Errorf("inspect interrupted endpoint: %w", servicehook.ClassifyExec(ctx, err))
	}
	if err == nil {
		var current *dockernetwork.EndpointSettings
		if inspection.Container.NetworkSettings != nil {
			current = inspection.Container.NetworkSettings.Networks[link.network]
		}
		if current != nil {
			ipv4, ipv6 := current.IPAddress, current.GlobalIPv6Address
			// A reconnect with a lost reply can leave only IPAM settings
			// until the stopped container starts. A running one needs live addresses.
			if state := inspection.Container.State; state != nil && !state.Running && !state.Restarting && current.IPAMConfig != nil {
				if !ipv4.IsValid() {
					ipv4 = current.IPAMConfig.IPv4Address
				}
				if !ipv6.IsValid() {
					ipv6 = current.IPAMConfig.IPv6Address
				}
			}
			if ipv4 != link.endpoint.IPAMConfig.IPv4Address || current.GwPriority != link.endpoint.GwPriority {
				return nshelper.InvalidRequest("interrupted endpoint was externally reattached with a different address or gateway priority")
			}
			if original := link.endpoint.IPAMConfig.IPv6Address; original.IsValid() && ipv6 != original {
				return nshelper.InvalidRequest("interrupted endpoint was externally reattached without its original IPv6 address %s", original)
			}
			for _, alias := range link.endpoint.Aliases {
				if !slices.Contains(current.Aliases, alias) {
					return nshelper.InvalidRequest("interrupted endpoint was externally reattached without its original aliases")
				}
			}
		} else {
			if _, err := link.docker.NetworkConnect(ctx, link.network, mobycl.NetworkConnectOptions{Container: link.id, EndpointConfig: link.endpoint}); err != nil {
				// A missing network is not a restored live caller container. Only
				// a container removed during reconnect needs no restoration.
				if !faulthook.OnlyMissingHostResource(err) {
					return fmt.Errorf("restore Ceph network endpoint: %w", servicehook.ClassifyExec(ctx, err))
				}
				if _, inspectErr := link.docker.ContainerInspect(ctx, link.id, mobycl.ContainerInspectOptions{}); inspectErr == nil || !faulthook.OnlyMissingHostResource(inspectErr) {
					return fmt.Errorf("restore Ceph network endpoint: %w", errors.Join(servicehook.ClassifyExec(ctx, err), servicehook.ClassifyExec(ctx, inspectErr)))
				}
			}
		}
		if link.enrollment != nil {
			if err := link.enrollment(ctx, false); err != nil {
				return err
			}
			if err := link.enrollment(ctx, true); err != nil {
				return err
			}
		}
	}
	if err := link.docker.Close(); err != nil {
		return fmt.Errorf("close interruption Docker client: %w", faulthook.ClassifyDocker(ctx, err))
	}
	link.complete = true
	return nil
}
