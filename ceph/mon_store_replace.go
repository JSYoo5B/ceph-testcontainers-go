package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// Replace starts this MON in a new container on the store and address it
// keeps, and waits for it to rejoin the quorum. The membership does not change:
// the MON keeps its name, rank and monmap entry. It needs
// MonitorStorage.WithVolume. DaemonOptions.WithImage starts the new container
// from another image, for example a newer release; with no option it uses the
// image this MON ran. The store is not checked against that image's release,
// and nothing makes the change reversible.
//
// Before it touches the running MON it refuses a replacement that would leave
// fewer than a majority of the monmap in quorum, a store that is not attached
// to this handle's container, and a store with no recorded address. It then
// removes the old container, confirms that nothing mounts the volume, and
// creates the new one with the recorded IPv4 address, in a mode that refuses to
// format a missing store. It returns the new handle; this handle names the
// removed container and is stale, also for MON a, whose embedded container of
// Container is then gone and whose fixture commands use the control container.
//
// If removal of the old container is unconfirmed, retry on this handle or
// terminate the cluster. When the old container is gone and address acquisition
// fails before creation, the error comes with a new handle without a container;
// Replace on that handle retries the bound store and pinned address. When a
// new container exists, the error comes with its handle. In both cases the
// store and its volume stay owned and nothing is formatted.
// A creation whose reply was lost is never replayed; only Terminate settles it.
//
// A MON that a failed Remove confirmed out of the monmap is refused with
// ErrInvalidRequest. If Remove failed without knowing whether the MON left the
// monmap, for example on a lost reply, this call may not refuse it. After any
// failed Remove, retry Remove or terminate the cluster.
//
//purpose:condition,lifetime
func (m *MonitorContainer) Replace(ctx context.Context, opts ...DaemonOptions) (*MonitorContainer, error) {
	c, err := m.cluster("MonitorContainer.Replace")
	if err != nil {
		return nil, err
	}
	return c.replaceMonitor(ctx, m, opts)
}

func (c *Container) replaceMonitor(ctx context.Context, handle *MonitorContainer, opts []DaemonOptions) (*MonitorContainer, error) {
	daemon, err := resolveDaemonOptions(opts)
	if err != nil {
		return nil, err
	}
	if err := c.checkClockArming(daemon); err != nil {
		return nil, err
	}
	if !c.settings.monitorVolume {
		return nil, invalidRequest("MonitorContainer.Replace needs MonitorStorage.WithVolume")
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	t := c.monitorTopology()
	cur, err := t.retainableMonitor(handle)
	if err != nil {
		return nil, err
	}
	name := cur.DaemonName
	store := c.monStores.Store(name)
	// An attachment with RemoveRequested set is accepted, so that Replace can
	// retry an unconfirmed removal; retryBeforeCreate is the exception for a
	// removal that was confirmed before the create failed.
	retryBeforeCreate := store != nil && store.Phase == monstore.Bound && store.Attachment == nil && cur.Container == nil
	if store == nil || !retryBeforeCreate && (store.Attachment == nil || cur.Container == nil || store.Attachment.ID != cur.GetContainerID()) {
		return nil, invalid(fmt.Errorf("monitor %s: its store is not attached to this handle's container", name))
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.monitorReplacementQuorum(ctx, name); err != nil {
		return nil, err
	}
	key, monmap, err := c.monitorReplacementMaterial(ctx)
	if err != nil {
		return nil, err
	}
	config, err := monitorJoinConfig(c.bootstrap.rawConfig())
	if err != nil {
		return nil, err
	}
	join := monitorJoin{name: name, config: config, key: key, monmap: monmap}
	image := cur.image
	if daemon.imageSet {
		image = daemon.image
	}
	join.clock = daemon.clock
	gens := c.monitorGenerations(name, func(ports []int) []testcontainers.ContainerCustomizer { return c.monitorJoinOptions(join, ports) }, monitorSocketReady(name))
	gens.beforeCreate = func(ctx context.Context) error { return c.clearAdminSocket(ctx, "mon."+name) }
	if !retryBeforeCreate {
		if err := c.native.fence(ctx, cur.GetContainerID()); err != nil {
			return nil, fmt.Errorf("settle monitor %s native commands: %w", name, err)
		}
	}
	var id string
	if retryBeforeCreate {
		id, err = store.StartGeneration(ctx, gens, image)
	} else {
		id, err = store.ReplaceGeneration(ctx, gens, image)
	}
	// Only a container that was created armed arms the name.
	if daemon.clock && gens.created[id] != nil {
		c.recordClockArming(name)
	}
	err = joinRefusal(ctx, name, gens.created[id], err)
	next, err := t.recordMonitorReplacement(cur, store.Attachment, gens.created[id], image, err)
	if err != nil {
		return next, monitorStartFailure(ctx, "", next, err)
	}
	return t.finishMonitorRejoin(ctx, next, "did not rejoin the quorum")
}

// finishMonitorRejoin confirms the generation published by Reopen or Replace.
// The caller holds c.mu and supplies the original startup deadline.
func (t monitorTopology) finishMonitorRejoin(ctx context.Context, next *MonitorContainer, failure string) (*MonitorContainer, error) {
	name := next.DaemonName
	_, fsid, err := t.bootstrap.confirmedTemplate()
	if err != nil {
		return next, err
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		// Survivors can still name the old generation until the next
		// election. Only the new process can answer on the cleared socket.
		local, err := t.localMonitorStatus(ctx, name, fsid)
		if err != nil {
			return false, err
		}
		if (local.State != "leader" && local.State != "peon") || !slices.Contains(local.QuorumNames, name) {
			return false, nil
		}
		status, err := daemonMaps{t.conn}.quorum(ctx)
		return status.MonMap.FSID == fsid && slices.Contains(status.QuorumNames, name), err
	}); err != nil {
		return next, monitorStartFailure(ctx, "readiness", next, fmt.Errorf("monitor %s %s: %w", name, failure, err))
	}
	return next, t.refreshMonitorConfig(ctx)
}

// monitorStartFailure returns err, a failed start or rejoin of next, with
// what Docker reports of its container. Without a container err is unchanged:
// nothing started.
func monitorStartFailure(ctx context.Context, phase string, next *MonitorContainer, err error) error {
	if next == nil || next.Container == nil {
		return err
	}
	return withStartupContext(ctx, phase, err, startupTarget{"mon." + next.DaemonName, next.Container})
}

// recordMonitorReplacement updates the roster from the store's attachment
// after a replacement attempt. The caller holds the topology lock.
func (t monitorTopology) recordMonitorReplacement(cur *MonitorContainer, attachment *monstore.Attachment, created testcontainers.Container, image string, err error) (*MonitorContainer, error) {
	name := cur.DaemonName
	if attachment != nil && cur.Container != nil && attachment.ID == cur.GetContainerID() {
		if attachment.RemoveRequested {
			return nil, fmt.Errorf("monitor %s removal is unconfirmed; retry Replace on the original handle: %w", name, err)
		}
		return nil, err
	}
	if name == "a" && cur.Container != nil && cur.Container == t.first {
		t.markFirstMonitorTerminated()
	}
	if created == nil {
		if attachment == nil {
			next := &MonitorContainer{DaemonName: name, owner: t.owner, image: image}
			t.roster.addMonitor(name, next)
			return next, err
		}
		t.roster.dropMonitor(name)
		return nil, errors.Join(err, fmt.Errorf("monitor %s has no container after its replacement; Terminate settles the store", name))
	}
	next := &MonitorContainer{DaemonName: name, owner: t.owner, image: image, Container: created}
	t.roster.addMonitor(name, next)
	return next, err
}

// monitorReplacementQuorum refuses a replacement that would leave fewer than a
// majority of the monmap in quorum while name is down. The caller holds c.mu.
func (c *Container) monitorReplacementQuorum(ctx context.Context, name string) error {
	status, err := daemonMaps{c.conn()}.quorum(ctx)
	if err != nil {
		return fmt.Errorf("inspect monitor membership: %w", err)
	}
	others, safe := status.quorumWithout(name)
	if !safe {
		return invalid(fmt.Errorf("replacing monitor %s would leave %d of %d monitors in quorum; add a monitor first", name, others, len(status.MonMap.Mons)))
	}
	return nil
}

// monitorReplacementMaterial starts the independent CLI control, so that no
// fixture command depends on a MON being added or replaced, and reads the
// shared mon. key and the live monmap. The caller holds c.mu.
func (c *Container) monitorReplacementMaterial(ctx context.Context) (key, monmap []byte, err error) {
	if err := c.ensureControlPlane(ctx); err != nil {
		return nil, nil, fmt.Errorf("start independent CLI control: %w", err)
	}
	key, err = c.conn().ceph(ctx, "auth", "get", "mon.")
	if err != nil {
		return nil, nil, err
	}
	// The monmap holds no secret, so a failed removal is not tracked.
	mapPath := "/tmp/tc-monmap-" + uuid.NewString()
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyRotationCleanupTimeout)
		defer cancel()
		_, _ = command(cleanupCtx, c.conn().cliContainer(), "rm", "-f", mapPath)
	}()
	if _, err := c.conn().ceph(ctx, "mon", "getmap", "-o", mapPath); err != nil {
		return nil, nil, err
	}
	monmap, err = readFile(ctx, c.conn().cliContainer(), mapPath)
	return key, monmap, err
}
