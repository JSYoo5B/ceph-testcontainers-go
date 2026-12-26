package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
)

// DetachedMonitor owns an offline, volume-backed MON store. Its MON remains
// in the monmap, so individual detachment requires a surviving majority. The
// cluster retains the volume until normal teardown. A handle is consumed by
// Reopen and cannot be used for a later generation.
type DetachedMonitor struct {
	group             *DetachedMonitors
	cluster           *Container
	name, image, fsid string
	survivors         string
	member            quorumMember
	store             *monstore.Volume
	source            *MonitorContainer
	ready             bool
	tool              *MonitorOfflineTool
}

// Name returns the retained MON name.
//
//purpose:observation
func (d *DetachedMonitor) Name() string { return d.name }

// ClusterFSID returns the cluster identity recorded before detachment.
//
//purpose:observation
func (d *DetachedMonitor) ClusterFSID() string { return d.fsid }

// Detach removes this MON's container while retaining its store, name,
// membership and pinned address. It requires MonitorStorage.WithVolume and a
// surviving majority quorum. No store is formatted and membership is not
// removed. The returned handle supports exclusive offline tools and Reopen.
//
// On a bridge, a non-MON container started during detachment can take
// this MON's address. Stop that container, Reopen the MON, then start
// the other container again.
//
// If removal is uncertain, the handle is returned with the error and remains
// owned, but tools and Reopen refuse it. Retry Detach on this original MON
// handle to finish removal, or terminate the cluster.
//
// A MON that a failed Remove confirmed out of the monmap is refused with
// ErrInvalidRequest. If Remove failed without knowing whether the MON left the
// monmap, for example on a lost reply, this call may not refuse it. After any
// failed Remove, retry Remove or terminate the cluster.
//
//purpose:condition,lifetime
func (m *MonitorContainer) Detach(ctx context.Context) (*DetachedMonitor, error) {
	c, err := m.cluster("MonitorContainer.Detach")
	if err != nil {
		return nil, err
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	return c.detachMonitor(ctx, m)
}

// detachMonitor runs while the caller holds c.mu.
func (c *Container) detachMonitor(ctx context.Context, handle *MonitorContainer) (*DetachedMonitor, error) {
	if !c.settings.monitorVolume {
		return nil, invalidRequest("MonitorContainer.Detach needs MonitorStorage.WithVolume")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	t := c.monitorTopology()
	d := t.detachedMonitor(handle.DaemonName)
	if d != nil {
		if d.group != nil {
			return nil, invalidRequest("monitor belongs to a coordinated detach")
		}
		if d.source != handle && !(handle.DaemonName == "a" && d.source.Container == handle.Container) {
			return nil, invalidRequest("monitor %s is already detached by another handle", handle.DaemonName)
		}
		gone := d.ready
		if !gone {
			_, err := d.source.State(ctx)
			if err != nil && !errdefs.IsNotFound(err) {
				return d, fmt.Errorf("inspect retained MON %s: %w", d.name, classifyDispatched(ctx, err))
			}
			gone = errdefs.IsNotFound(err)
		}
		if err := c.refreshDetachSurvivors(ctx, d, gone); err != nil {
			return d, err
		}
		if d.ready {
			return d, c.offlineMonitorControl(ctx, d)
		}
	} else {
		cur, err := t.retainableMonitor(handle)
		if err != nil {
			return nil, err
		}
		store := c.monStores.Store(cur.DaemonName)
		if store == nil || store.Phase != monstore.Bound || store.Endpoint == nil || store.Attachment == nil || cur.Container == nil || store.Attachment.ID != cur.GetContainerID() {
			return nil, invalidRequest("monitor %s has no ready store attached to this generation", cur.DaemonName)
		}
		if err := c.monitorReplacementQuorum(ctx, cur.DaemonName); err != nil {
			return nil, err
		}
		if _, _, err := c.monitorReplacementMaterial(ctx); err != nil {
			return nil, err
		}
		fsid, err := (osdMap{c.conn()}).fsid(ctx)
		if err != nil {
			return nil, err
		}
		status, err := (daemonMaps{c.conn()}).quorum(ctx)
		if err != nil {
			return nil, err
		}
		survivors, err := detachSurvivors(status, cur.DaemonName)
		if err != nil {
			return nil, err
		}
		var member quorumMember
		for _, m := range status.MonMap.Mons {
			if m.Name == cur.DaemonName {
				member = m
			}
		}
		d = &DetachedMonitor{cluster: c, name: cur.DaemonName, image: cur.image, fsid: fsid, store: store, source: cur, survivors: survivors, member: member}
		t.recordDetachedMonitor(d)
	}
	return d, c.stopRetainedMonitor(ctx, d, false)
}

// Once removal is certain, a lost quorum must not prevent finishing
// cleanup. Bound the refresh and retain the last confirmed survivors
// when the control container can no longer read the map.
func (c *Container) refreshDetachSurvivors(ctx context.Context, d *DetachedMonitor, gone bool) error {
	if gone {
		query, cancel := context.WithTimeout(ctx, monitorQuorumProcessTimeout)
		defer cancel()
		ctx = query
	}
	status, err := (daemonMaps{c.conn()}).quorum(ctx)
	if err != nil {
		if gone {
			return nil
		}
		return err
	}
	survivors, err := detachSurvivors(status, d.name)
	if err != nil {
		if gone {
			return nil
		}
		return err
	}
	d.survivors = survivors
	return nil
}

func detachSurvivors(status QuorumStatus, name string) (string, error) {
	if _, safe := status.quorumWithout(name); !safe {
		return "", invalidRequest("detaching monitor %s would leave no majority quorum", name)
	}
	return monitorBootstrapAddresses(status.withoutMonitor(name))
}

// stopRetainedMonitor runs while the caller holds c.mu.
func (c *Container) stopRetainedMonitor(ctx context.Context, d *DetachedMonitor, coordinated bool) error {
	t := c.monitorTopology()
	if err := c.native.fence(ctx, d.source.GetContainerID()); err != nil {
		return fmt.Errorf("settle monitor %s native commands: %w", d.name, err)
	}
	gens := c.monitorGenerations(d.name, nil, nil)
	if err := d.store.StopGeneration(ctx, gens); err != nil {
		return err
	}
	if d.name == "a" && d.source.Container == t.first {
		t.markFirstMonitorTerminated()
	}
	t.roster.dropMonitor(d.name)
	d.ready = true
	if coordinated {
		return nil
	}
	return c.offlineMonitorControl(ctx, d)
}

// offlineMonitorControl pins the independent CLI to the confirmed survivors
// while the detached MON remains a monmap member. It does not change membership.
func (c *Container) offlineMonitorControl(ctx context.Context, d *DetachedMonitor) error {
	if d.survivors == "" {
		return nil
	}
	if err := copyMonitorHost(ctx, c.conn().cliContainer(), d.survivors, ""); err != nil {
		return fmt.Errorf("select surviving MON bootstrap addresses: %w", err)
	}
	// Only an unfinished copy needs a fallback. A later membership
	// refresh may replace every address that we just installed.
	d.survivors = ""
	return nil
}

// currentDetachedMonitor checks handle and store generation with c.mu held.
func (c *Container) currentDetachedMonitor(d *DetachedMonitor) error {
	if d == nil || d.cluster != c || c.monitorTopology().detachedMonitor(d.name) != d || c.monStores.Store(d.name) != d.store {
		return invalidRequest("detached MON handle is stale or belongs to another cluster")
	}
	if !d.ready || d.store.Phase != monstore.Bound || d.store.Attachment != nil {
		if d.group != nil {
			return invalidRequest("incomplete coordinated detach; call Terminate on the cluster")
		}
		return invalidRequest("monitor %s detachment is incomplete or its store has a generation attached; retry Detach or terminate the cluster", d.name)
	}
	return nil
}

// Reopen starts the retained MON on its existing volume and pinned address,
// then waits for it to rejoin the quorum. It refuses an open or unconfirmed
// offline tool; Close the tool first. DaemonOptions.WithImage selects a new
// image, otherwise the original MON image is used. A missing store is refused,
// never formatted. Successful creation consumes this detached handle even if
// startup fails; the returned MON handle owns that partial generation.
// If creation loses its reply without returning a container, the detached
// record retains an unknown attachment. No tool or retry may start another
// generation; only cluster Terminate settles that outcome by its owned-label
// scan. A failure before creation leaves this handle retryable.
//
//purpose:condition,lifetime
func (d *DetachedMonitor) Reopen(ctx context.Context, opts ...DaemonOptions) (*MonitorContainer, error) {
	if d == nil || d.cluster == nil {
		return nil, invalidRequest("DetachedMonitor.Reopen needs an owned handle")
	}
	daemon, err := resolveDaemonOptions(opts)
	if err != nil {
		return nil, err
	}
	c := d.cluster
	if err := c.checkClockArming(daemon); err != nil {
		return nil, err
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := c.currentDetachedMonitor(d); err != nil {
		return nil, err
	}
	if d.group != nil {
		return nil, invalidRequest("use DetachedMonitors.Reopen for a coordinated detach")
	}
	if d.tool != nil {
		return nil, invalidRequest("monitor %s has an open or unconfirmed offline tool; close it before Reopen", d.name)
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	// Detach already selected survivors. A later membership refresh may
	// have replaced all of them in the control configuration.
	if _, err := d.store.OfflineVolume(ctx); err != nil {
		return nil, err
	}
	var status QuorumStatus
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		var queryErr error
		status, queryErr = (daemonMaps{c.conn()}).quorum(ctx)
		return queryErr == nil && status.hasMajority(), queryErr
	}); err != nil {
		return nil, fmt.Errorf("wait for surviving MON quorum before reopen: %w", err)
	}
	if err := d.checkMonmap(status); err != nil {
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
	join := monitorJoin{name: d.name, config: config, key: key, monmap: monmap, clock: daemon.clock}
	image := d.image
	if daemon.imageSet {
		image = daemon.image
	}
	next, startErr := d.startRetained(ctx, join, image)
	t := c.monitorTopology()
	if startErr != nil {
		return next, startErr
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		status, err := (daemonMaps{c.conn()}).quorum(ctx)
		return slices.Contains(status.QuorumNames, d.name), err
	}); err != nil {
		return next, fmt.Errorf("monitor %s did not rejoin quorum: %w", d.name, err)
	}
	return next, t.refreshMonitorConfig(ctx)
}

// closeOfflineMonitorTools runs before store release during Terminate, with
// the topology lock held. A failed close retains its handle for the next call.
func (c *Container) closeOfflineMonitorTools(ctx context.Context) error {
	var errs []error
	for _, d := range c.monitorTopology().detachedMonitorHandles() {
		if d.tool != nil {
			if err := d.tool.closeLocked(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// checkMonmap refuses a same-name member whose retained native endpoint changed.
func (d *DetachedMonitor) checkMonmap(status QuorumStatus) error {
	if status.MonMap.FSID != d.fsid {
		return invalidRequest("retained monitor %s belongs to another cluster FSID", d.name)
	}
	for _, member := range status.MonMap.Mons {
		if member.Name == d.name {
			if !slices.Equal(member.PublicAddrs.Addrvec, d.member.PublicAddrs.Addrvec) {
				return invalidRequest("retained monitor %s monmap address changed", d.name)
			}
			return nil
		}
	}
	return invalidRequest("retained monitor %s is no longer a monmap member", d.name)
}

// checkDetachedMonitorMembership reads the surviving quorum before native store
// access. The caller holds c.mu; startupTimeout bounds election/read retries.
func (c *Container) checkDetachedMonitorMembership(ctx context.Context, d *DetachedMonitor) error {
	var status QuorumStatus
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		var err error
		status, err = (daemonMaps{c.conn()}).quorum(ctx)
		return err == nil && status.hasMajority(), err
	}); err != nil {
		return err
	}
	return d.checkMonmap(status)
}

// startRetained runs while the caller holds c.mu.
func (d *DetachedMonitor) startRetained(ctx context.Context, join monitorJoin, image string) (*MonitorContainer, error) {
	c := d.cluster
	gens := c.monitorGenerations(d.name, func(ports []int) []testcontainers.ContainerCustomizer { return c.monitorJoinOptions(join, ports) }, monitorSocketReady(d.name))
	gens.beforeCreate = func(ctx context.Context) error { return c.clearAdminSocket(ctx, "mon."+d.name) }
	id, startErr := d.store.StartGeneration(ctx, gens, image)
	ctr := gens.created[id]
	if ctr == nil {
		return nil, startErr
	}
	next := &MonitorContainer{DaemonName: d.name, owner: c, image: image, Container: ctr}
	t := c.monitorTopology()
	t.roster.addMonitor(d.name, next)
	t.forgetDetachedMonitor(d.name)
	if join.clock {
		c.recordClockArming(d.name)
	}
	return next, joinRefusal(ctx, d.name, ctr, startErr)
}
