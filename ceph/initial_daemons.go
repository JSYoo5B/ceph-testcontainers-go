package ceph

import (
	"context"
)

// initialOSDStarts bounds how many initial OSD containers Run creates and
// starts at once.
const initialOSDStarts = 4

// startInitialOSDs adds the initial OSDs of Run. It registers them one after
// another, so that their IDs, keys and CRUSH host buckets are allocated in
// the order of the layout as with sequential AddOSD calls, then
// creates and starts their containers concurrently and waits for all of them
// to be up and in. It holds c.mu throughout, like AddOSD; the
// concurrent container starts do not take it. Every registered OSD stays in
// c.fleet.osdHandles, with its container when one was created, also when another OSD
// fails, so that Terminate removes them all.
func (c *Container) startInitialOSDs(ctx context.Context) error {
	if c.settings.osds == 0 {
		return nil
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.settings.checkOSDFileCapacity(c.settings.essentialImage, c.staticFacts().CephVersion); err != nil {
		return err
	}
	buckets := make(map[string]bool)
	launches := make([]osdLaunch, 0, c.settings.osds)
	for i := range c.settings.osds {
		var config OSDConfig
		if len(c.settings.initialOSDs) != 0 {
			config = c.settings.initialOSDs[i]
		}
		config, err := normalizeOSDConfig(resolveOSDDefaults(c.settings, config))
		if err != nil {
			return err
		}
		launch, err := c.osdFleet().registerOSD(ctx, config, c.settings.essentialImage, buckets)
		if err != nil {
			return err
		}
		launches = append(launches, launch)
	}
	if err := c.osdFleet().startOSDs(ctx, launches); err != nil {
		return err
	}
	ids := make([]int, len(launches))
	for i, launch := range launches {
		ids[i] = launch.osd.ID
	}
	if pending, err := (osdMap{c.conn()}).waitUpPending(ctx, ids); err != nil {
		return withStartupContext(ctx, "readiness", err, osdStartupTargets(launches, pending)...)
	}
	for _, launch := range launches {
		if err := (osdMap{c.conn()}).assignDeviceClass(ctx, launch.osd); err != nil {
			return err
		}
		launch.osd.placementReady = true
	}
	return nil
}

// startInitialManagers creates and starts the first initial MGR without
// waiting for it to register, so that it boots while Run adds the initial
// OSDs, which need no MGR to register or boot. finishInitialManagers then
// waits for it and adds the others, so that the first MGR still becomes the
// active one. Every MGR is owned from the creation of its identity, as with
// AddManager.
func (c *Container) startInitialManagers(ctx context.Context) error {
	if c.settings.managers == 0 {
		return nil
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	_, err := c.monitorTopology().startManager(ctx, daemonName(0), c.managerLaunch(DaemonOptions{}))
	return err
}

// finishInitialManagers waits for the first initial MGR to register, then
// adds the other initial MGRs one after another.
func (c *Container) finishInitialManagers(ctx context.Context) error {
	if c.settings.managers == 0 {
		return nil
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := (daemonMaps{c.conn()}).waitManagerRegistered(ctx, daemonName(0)); err != nil {
		return withStartupContext(ctx, "readiness", err, c.managerStartupTarget(daemonName(0)))
	}
	for i := 1; i < c.settings.managers; i++ {
		name := daemonName(i)
		if _, err := c.monitorTopology().startManager(ctx, name, c.managerLaunch(DaemonOptions{})); err != nil {
			return err
		}
		if err := (daemonMaps{c.conn()}).waitManagerRegistered(ctx, name); err != nil {
			return withStartupContext(ctx, "readiness", err, c.managerStartupTarget(name))
		}
	}
	return nil
}

// managerStartupTarget is the startup target of the owned MGR name. The
// caller holds c.mu.
func (c *Container) managerStartupTarget(name string) startupTarget {
	target := startupTarget{name: "mgr." + name}
	if mgr := c.members.roster.manager(name); mgr != nil {
		target.container = mgr.Container
	}
	return target
}
