package ceph

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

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
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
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
