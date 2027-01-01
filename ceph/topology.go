package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// daemonMaps is the cluster's native MON quorum and MGR map view: the quorum
// status, the removal of one MON from the monmap and the wait for a manager to
// register. It holds no state and takes no lock; the roster stays on Container
// under Container.mu.
type daemonMaps struct {
	conn cephConn
}

// MonitorContainer is an owned quorum member. Stop/Start preserves its store;
// MonitorContainer.Remove explicitly removes membership and deletes the container.
// Use Remove for managed removal. The embedded Terminate deletes only
// the Docker container. It leaves fixture inventory and native membership
// behind, and subsequent Stop or Start can fail on the missing container.
type MonitorContainer struct {
	testcontainers.Container
	DaemonName string
	owner      *Container
	image      string
}

func daemonName(index int) string {
	if index < 26 {
		return string(rune('a' + index))
	}
	return fmt.Sprintf("node-%d", index)
}

// adminCLIOptions is the container recipe of an idle container that runs the
// CLI with the admin identity: the control container, the feature client and
// their replacements. It is ready when it reaches the cluster.
func (c *Container) adminCLIOptions(member string) []testcontainers.ContainerCustomizer {
	return append([]testcontainers.ContainerCustomizer{
		c.adminClient(), c.quorumMember(member), c.startup.ownedLabel(), WithIdleEntrypoint(),
		clusterutil.WaitReady(c.settings.startupTimeout, wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})),
	}, c.runDir.mounts()...)
}

// ensureControlPlane is called while topology holds c.mu. Separating CLI from
// MON a keeps topology operations available when that quorum member is stopped.
func (c *Container) ensureControlPlane(ctx context.Context) error {
	return c.controlPlane.ensure(ctx, func() (testcontainers.Container, error) {
		ctr, err := testcontainers.Run(ctx, c.settings.essentialImage, c.adminCLIOptions("control")...)
		if ctr == nil {
			return nil, withStartupContext(ctx, "", err, startupTarget{name: "control"})
		}
		return ctr, withStartupContext(ctx, "", err, startupTarget{"control", ctr})
	})
}

// monitorsLocked lists the owned MONs. The caller holds c.mu.
func (t monitorTopology) monitorsLocked() []*MonitorContainer {
	result := make([]*MonitorContainer, 0, t.roster.monitorCount()+1)
	if t.firstMonitorStands() {
		result = append(result, &MonitorContainer{Container: t.first, DaemonName: "a", owner: t.owner, image: t.settings.essentialImage})
	}
	for _, mon := range t.roster.eachMonitor() {
		result = append(result, mon)
	}
	slices.SortFunc(result, func(a, b *MonitorContainer) int { return strings.Compare(a.DaemonName, b.DaemonName) })
	return result
}

// quorum implements Observer.QuorumStatus.
func (dm daemonMaps) quorum(ctx context.Context) (QuorumStatus, error) {
	control, err := dm.conn.controlContainer(ctx)
	if err != nil {
		return QuorumStatus{}, fmt.Errorf("select monitor quorum control: %w", err)
	}
	return queryMonitorQuorum(ctx, control)
}

// waitForQuorum implements the observer wait and is available to cluster startup.
func (c *Container) waitForQuorum(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	return c.pollCluster(ctx, func() (bool, error) {
		status, err := daemonMaps{c.conn()}.quorum(ctx)
		return status.hasMajority(), err
	})
}

// AddMonitor joins a new named MON from the live quorum's map and shared key.
// Existing daemon data is retained; a partial new member remains owned on error.
// A name starts with a letter or digit, contains only letters, digits, '_',
// '.' and '-', and is at most 79 bytes long, the longest name whose admin
// socket path Ceph can bind. Another name is refused with ErrInvalidRequest
// before anything is created.
// DaemonOptions.WithImage starts this one MON from another image; the default is the
// essential image. Options are validated before the topology lock is taken or
// anything is created.
//
// In stretch mode, declare a data zone for each additional MON with
// ZoneConfig.WithMonitorZones. Other placements return ErrInvalidRequest.
// Names already in the monmap are refused, and a can never be reused. The
// first call also starts the independent control container. After joining, it
// copies the new quorum's addresses into the mon_host of every owned daemon's
// ceph.conf, including stopped daemons; if only that copy failed, retry
// RefreshMonitorConfig. Caller-owned client containers are not updated (see
// RefreshClientMonitorConfig). A partially started member stays owned on
// error.
//
//purpose:construction,condition
func (c *Container) AddMonitor(ctx context.Context, name string, opts ...DaemonOptions) (*MonitorContainer, error) {
	if z := c.settings.zones; z.stretch() {
		declared := slices.ContainsFunc(z.monitors, func(p DaemonZone) bool { return p.Name == name })
		if !declared || z.monitorZone(name) == z.monitorZone(z.tiebreaker) {
			return nil, invalidRequest("stretch mode requires a data zone for monitor %q in WithMonitorZones", name)
		}
	}
	return c.addMonitor(ctx, name, opts...)
}

// Run has already validated the initial MONs, including the tiebreaker.
func (c *Container) addMonitor(ctx context.Context, name string, opts ...DaemonOptions) (*MonitorContainer, error) {
	if err := validateDaemonName("monitor", name); err != nil {
		return nil, err
	}
	daemon, err := resolveDaemonOptions(opts)
	if err != nil {
		return nil, err
	}
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	if (name == "a" && !c.monitorTopology().firstMonitorTerminated()) || c.members.roster.monitor(name) != nil {
		return nil, invalidRequest("monitor %s is already owned", name)
	}
	if name == "a" {
		return nil, invalidRequest("primary monitor name a cannot be reused")
	}
	if err := c.checkClockArming(daemon); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	join, err := c.monitorJoinMaterial(ctx, name)
	if err != nil {
		return nil, err
	}
	config, err := monitorJoinConfig(c.bootstrap.rawConfig())
	if err != nil {
		return nil, err
	}
	mon := &MonitorContainer{DaemonName: name, owner: c, image: c.settings.monitorImage(daemon)}
	c.members.roster.addMonitor(name, mon)
	// The owned MON, also a partial one, keeps the arming it asked for.
	if daemon.clock {
		c.recordClockArming(name)
	}
	join.config = config
	if err := c.startJoiningMonitor(ctx, mon, join); err != nil {
		return mon, withStartupContext(ctx, "", err, startupTarget{"mon." + name, mon.Container})
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		status, err := daemonMaps{c.conn()}.quorum(ctx)
		return slices.Contains(status.QuorumNames, name), err
	}); err != nil {
		return mon, withStartupContext(ctx, "readiness", fmt.Errorf("join monitor %s to quorum: %w", name, err), startupTarget{"mon." + name, mon.Container})
	}
	return mon, c.monitorTopology().refreshMonitorConfig(ctx)
}

// monitorJoinConfig is the cluster configuration a joining MON starts from:
// the bootstrap configuration without its initial-members setting.
func monitorJoinConfig(bootstrap []byte) ([]byte, error) {
	config, err := cephconf.DeleteGlobal(bootstrap, "mon initial members")
	if err != nil {
		return nil, fmt.Errorf("prepare joining monitor configuration: %w", err)
	}
	return config, nil
}

// monitorJoin is what a joining MON starts from: the cluster configuration
// without the initial-members line, the shared mon. key and the live monmap.
type monitorJoin struct {
	endpoint            testcontainers.ContainerCustomizer
	name                string
	config, key, monmap []byte
	// clock asks for clock instrumentation of this container even when the
	// name is not armed yet (MonitorContainer.Replace with
	// WithClockInstrumentation).
	clock bool
}

// monitorJoinMaterial refuses a name the live monmap already has, starts the
// independent CLI control and reads the shared mon. key and the live monmap.
// The caller holds c.mu.
func (c *Container) monitorJoinMaterial(ctx context.Context, name string) (monitorJoin, error) {
	join := monitorJoin{name: name}
	status, err := daemonMaps{c.conn()}.quorum(ctx)
	if err != nil {
		return join, fmt.Errorf("inspect monitor membership: %w", err)
	}
	if status.hasMonitor(name) {
		return join, invalidRequest("monitor %s is already registered", name)
	}
	join.key, join.monmap, err = c.monitorReplacementMaterial(ctx)
	if err == nil && !c.settings.hostNetwork {
		join.endpoint, err = c.joinBridgeEndpoint(ctx, status)
	}
	return join, err
}

// startJoiningMonitor starts mon's container. On the host network it reserves
// the MON ports first and retries a lost port race with a fresh reservation;
// any other failure, or the last attempt's, returns with mon still owned. The
// caller holds c.mu.
func (c *Container) startJoiningMonitor(ctx context.Context, mon *MonitorContainer, join monitorJoin) error {
	if c.settings.monitorVolume {
		// The first generation of the MON's own store volume. The admin
		// socket is cleared before every creation, so that a socket a MON
		// that lost its host ports left cannot pass the next one's ready check.
		gens := c.monitorGenerations(join.name, func(ports []int) []testcontainers.ContainerCustomizer {
			return c.monitorJoinOptions(join, ports)
		}, monitorSocketReady(join.name))
		gens.beforeCreate = func(ctx context.Context) error { return c.clearAdminSocket(ctx, "mon."+join.name) }
		ctr, err := c.startMonitorStore(ctx, join.name, mon.image, gens)
		if ctr != nil {
			mon.Container = ctr
		}
		return joinRefusal(ctx, join.name, ctr, err)
	}
	// The admin socket is cleared before every creation, so that a socket a
	// MON that lost its host ports left cannot pass the next one's ready check.
	create := func(ctx context.Context, ports []int) (testcontainers.Container, error) {
		if err := c.clearAdminSocket(ctx, "mon."+join.name); err != nil {
			return nil, err
		}
		return c.runDaemon(ctx, mon.image, c.monitorJoinOptions(join, ports)...)
	}
	ctr, err := c.startMonitorRetryingPorts(ctx, monitorPortStart{
		host: c.settings.hostNetwork,
		attempt: func(ctx context.Context) (testcontainers.Container, bool, error) {
			// A failed bootstrap can persist its lost port in store.db.
			if err := c.prepareMonitorCapacity(ctx, join.name); err != nil {
				return nil, false, err
			}

			if !c.settings.hostNetwork {
				ctr, err := create(ctx, nil)
				return ctr, false, err
			}
			ctr, _, started, err := c.startOnLeasedPorts(ctx, false, c.settings.essentialImage, c.staticFacts().PublicAddress, create)
			return ctr, started, err
		},
		discard: terminateLostPortsMonitor,
	})
	if ctr != nil {
		mon.Container = ctr
	}
	return joinRefusal(ctx, join.name, ctr, err)
}

// joinRefusal returns the failed start err of joining MON name with the
// refusal that its script printed; without a failure or a refusal err is
// unchanged.
func joinRefusal(ctx context.Context, name string, ctr testcontainers.Container, err error) error {
	if err != nil {
		_, err = withBootstrapRefusal(ctx, "mon."+name, ctr, err)
	}
	return err
}

// monitorSocketReady checks the admin socket on a bridge and after a store start.
func monitorSocketReady(name string) []string {
	return []string{"test", "-S", adminSocketPath("mon." + name)}
}

// monitorJoinOptions is the container recipe of a joining MON: the join
// script with the configuration, key and monmap, its readiness check, and either
// the reserved host ports (created, not started) or the kept bridge address.
// ports is nil on a bridge. The caller holds Container.mu.
func (c *Container) monitorJoinOptions(join monitorJoin, ports []int) []testcontainers.ContainerCustomizer {
	opts := []testcontainers.ContainerCustomizer{c.adminClient(),
		testcontainers.WithEntrypoint("/bin/sh", "/tc/mon-join.sh"), testcontainers.WithCmd(),
		testcontainers.WithEnv(c.settings.monitorJoinEnvironment(join.name)),
		testcontainers.WithFiles(scriptFile("mon-join"), textFile("/etc/ceph/ceph.conf", join.config, 0o644),
			textFile("/etc/ceph/mon.keyring", join.key, 0o600), textFile("/tc/monmap", join.monmap, 0o600))}
	if ports != nil {
		// The admin socket appears before the store opens. Wait for bind
		// here so a conflict still fails Start while the store is fresh.
		ready := []string{"python3", "-I", "-c", monstore.ListenersReadyScript, strconv.Itoa(len(ports))}
		opts = append(opts, clusterutil.WaitReady(c.settings.startupTimeout, wait.ForExec(ready)))
		portEnv := c.settings.monitorPortEnvironment(ports)
		portEnv["CEPH_PUBLIC_ADDRESS"] = c.staticFacts().PublicAddress
		opts = append(opts, testcontainers.WithNoStart(), testcontainers.WithEnv(portEnv))
	} else {
		opts = append(opts, clusterutil.WaitReady(c.settings.startupTimeout, wait.ForExec(monitorSocketReady(join.name))))
		opts = append(opts, c.nets.keepMonitorAddress(c.staticFacts().NetworkName, join.name))
		if join.endpoint != nil {
			opts = append(opts, join.endpoint)
		}
	}
	opts = append(opts, c.boundedStores.mount("mon."+join.name, "/var/lib/ceph/mon/ceph-"+join.name)...)
	opts = append(opts, c.runDir.mounts()...)
	opts = append(opts, c.clockFiles(join.name, join.clock)...)
	return append(opts, c.quorumMember("mon."+join.name), c.startup.ownedLabel())
}

// removeMonitor implements MonitorContainer.Remove, which documents the behavior. The caller
// checks the handle under the topology lock.
func (c *Container) removeMonitor(ctx context.Context, handle *MonitorContainer) error {
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.closed {
		return errClusterTerminated
	}
	if err := c.monitorTopology().retireMonitor(ctx, handle); err != nil {
		return err
	}
	c.disarmClock(handle.DaemonName)
	return nil
}

// retireMonitor kills the MON of handle while a majority quorum survives
// without it, removes it from the native membership, terminates its container,
// refreshes the monitor configuration of the survivors and drops it from the
// membership. The caller holds c.mu and has admitted the call.
func (t monitorTopology) retireMonitor(ctx context.Context, handle *MonitorContainer) error {
	name := handle.DaemonName
	mon, err := t.currentMonitor(handle)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, t.settings.startupTimeout)
	defer cancel()
	var status QuorumStatus
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		current, err := daemonMaps{t.conn}.quorum(ctx)
		if err != nil {
			return false, err
		}
		if len(current.MonMap.Mons) == 0 {
			return false, errors.New("native monitor membership map is empty")
		}
		if current.MonMapEpoch == 0 || current.MonMap.FSID == "" {
			return false, errors.New("native monitor membership lacks its epoch or FSID")
		}
		status = current
		return true, nil
	}); err != nil {
		return fmt.Errorf("inspect monitor %s membership before removal: %w", name, err)
	}
	removal := t.removedMonitors[name]
	dispatch := status.hasMonitor(name) && (removal == nil || removal.absent == 0)
	if dispatch {
		if t.settings.zones.stretch() {
			membership, err := readStretchMonMap(ctx, t.conn)
			if err != nil {
				return err
			}
			if err := membership.checkRemoval(name); err != nil {
				return err
			}
		}
		if _, safe := status.quorumWithout(name); !safe {
			return invalidRequest("removing this monitor would lose quorum; add a replacement first")
		}
	}
	if t.fenceNative != nil && mon.Container != nil {
		if err := t.fenceNative(ctx, mon.GetContainerID()); err != nil {
			return fmt.Errorf("settle monitor %s native commands: %w", name, err)
		}
	}
	// Stop the MON before it leaves the membership, as Ceph's manual removal
	// procedure does. Committing the removal renumbers the survivors' ranks,
	// and each of them then drops every client session. A warm client hunts
	// again from a monmap that still lists the removed MON. If that MON still
	// runs, it can authenticate the client and go away before the session is
	// ready: the client keeps it as its session, its messenger retries the
	// gone address forever, and the keepalive timeout, which needs the
	// session's features, never fires. A killed MON authenticates nobody, so
	// the client settles on a survivor. The surviving majority was checked
	// above and elects without it.
	if mon.Container != nil {
		if err := t.killMonitor(ctx, mon.Container); err != nil {
			return fmt.Errorf("stop monitor %s before its removal: %w", name, err)
		}
	}
	if removal == nil {
		removal = &monitorRemoval{name: name, before: monitorViewSummary(status), via: "preflight", reply: "not sent"}
	}
	removal.observe(status)
	if dispatch {
		status, err = (daemonMaps{t.conn}).survivorQuorum(ctx, status, name)
		if err != nil {
			return fmt.Errorf("wait for quorum after stopping monitor %s: %w", name, err)
		}
		removal.observe(status)
	}
	if dispatch && status.hasMonitor(name) {
		// The removed MON no longer runs; the CLI hunts only the survivors.
		survivors := status.withoutMonitor(name)
		hosts, err := monitorBootstrapAddresses(survivors)
		if err != nil {
			return fmt.Errorf("select surviving monitors before removing %s: %w", name, err)
		}
		removal.before = monitorViewSummary(status)
		if err := (daemonMaps{t.conn}).removeMonitorMember(ctx, hosts, status.MonMap.FSID, removal); err != nil {
			return fmt.Errorf("remove monitor %s from native membership: %w", name, err)
		}
	}
	// An election can discard an acknowledged proposal. Only a fresh
	// Remove may try again, and only until a majority confirms absence.
	// After that the same name may belong to another MON.
	if t.removedMonitors == nil {
		t.removedMonitors = make(map[string]*monitorRemoval)
	}
	t.removedMonitors[name] = removal
	// A failed AddMonitor can own a descriptor before any container or map
	// member exists. Membership can also be gone after a previous removal
	// succeeded but Docker cleanup failed. Neither case changes quorum.
	if mon.Container != nil {
		if err := mon.Terminate(ctx); !onlyMissingHostResource(err) {
			return fmt.Errorf("terminate removed monitor %s container: %w", name, classifyDispatched(ctx, err))
		}
	}
	// Removing a MON can elect a new leader after the membership command has
	// committed. Keep cleanup ownership until a fresh native view confirms the
	// remaining quorum and the control client's bootstrap addresses are copied.
	if err := t.refreshMonitorConfigAfterRemoval(ctx, name); err != nil {
		return fmt.Errorf("refresh control configuration after removing monitor %s: %w", name, err)
	}
	// A removed MON never comes back on its store: the record is released
	// once nothing mounts the volume, and kept with the handle for a retry
	// while that is uncertain. A later MON of the same name gets a new store.
	if err := t.monStores.Retire(ctx, name); err != nil {
		return fmt.Errorf("release the store of removed monitor %s: %w", name, err)
	}
	delete(t.removedMonitors, name)
	// MON a is the embedded first container until a replacement moved it
	// into the roster (replaceMonitor).
	if t.roster.monitor(name) == mon {
		t.roster.dropMonitor(name)
	} else if name == "a" {
		t.markFirstMonitorTerminated()
	}
	return nil
}

// refreshMonitorConfig refreshes the control configuration after a monitor
// change. The caller holds c.mu.
func (t monitorTopology) refreshMonitorConfig(ctx context.Context) error {
	return t.refreshMonitorConfigAfterRemoval(ctx, "")
}

// RefreshMonitorConfig copies the live quorum's bootstrap addresses into the
// global mon_host entry of every owned daemon's ceph.conf, including stopped
// daemons, without starting or restarting them. Other entries and comments are
// retained. Caller-owned clients and multicluster daemon configs are not copied.
//
// AddMonitor and MonitorContainer.Remove already refresh these files. Retry this method
// after an AddMonitor that joined native membership but could not copy every
// config; retry MonitorContainer.Remove itself after a partial removal. Successful copies
// and the future-client template are retained on partial failure. Repeating a
// refresh reads each current file and skips copies that are already up to date.
// External config writers must not race this operation: Docker has no file CAS.
//
//purpose:condition,handoff
func (c *Container) RefreshMonitorConfig(ctx context.Context) error {
	if c == nil {
		return invalid(errors.New("ceph cluster is unavailable"))
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	return c.monitorTopology().refreshMonitorConfig(ctx)
}

// lockTopologyStep admits one topology step in the order of composition rule
// 6: the context, then the topology lock, then a terminated cluster. On
// success the caller owns c.mu.Unlock; on error nothing is held.
func (c *Container) lockTopologyStep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	if c.closed {
		c.mu.Unlock()
		return errClusterTerminated
	}
	return nil
}

// Unlike Mutex.Lock, waiting for serialized topology work must respect the
// caller's deadline. The caller owns Unlock after this helper succeeds.
func (c *Container) lockTopology(ctx context.Context) error {
	return lockTopologyMutex(ctx, &c.mu)
}
