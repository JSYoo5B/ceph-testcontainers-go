package ceph

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// DefaultImage is the published official Tentacle aggregate, which supplies
// every dependency role on both native architectures. It is a release tag of
// ceph-testcontainers-images: a compatible rebuild replaces the image under
// the same tag, and the Docker engine's pull and cache policy decides when a
// host picks it up. Pass a digest reference or a local image ID to Run for an
// exact build. Explicit ImageSet selections avoid unused feature roles.
const DefaultImage = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"

//go:embed internal/scripts/*.sh
var scripts embed.FS

// Container embeds the container of MON a and owns the other MONs, the
// separate control container of a cluster with more than one MON, the MGRs,
// the OSDs, the optional RGW and MDS services and the network.
// Use Terminate to clean up the entire cluster. Generic Run options customize
// the MON; module options configure the cluster. Use WithHostNetwork to change
// cluster networking, rather than changing only the MON's network mode.
type Container struct {
	testcontainers.Container
	mu sync.Mutex
	// controlPlane is the separate control container and the lock that guards
	// it; see controlPlaneState.
	controlPlane controlPlaneState
	// toolkit is the feature-client cache; see featureClientState for what
	// guards each part.
	toolkit featureClientState
	// bootstrap is the first MON's configuration, admin keyring and Ceph
	// version and the lock that guards the first two; see bootstrapRecord.
	bootstrap bootstrapRecord
	// startup is the owner label ID, the first MON's key-type support and
	// image ID, and the test seam of the labeled-container removal; see
	// startupIdentity. It has no lock: it is written before the cluster is
	// shared.
	//testdouble:nil-default-hook
	startup  startupIdentity
	settings options
	// clock is the admitted clock interposer, recorded before any daemon
	// starts, and the armed MON names under mu.
	clock clockState
	// ledger is the auth records and the daemon exec seam, owned by
	// authLedger; see authLedgerState.
	ledger authLedgerState
	// members is the MON and MGR membership, owned by monitorTopology; see
	// membershipState.
	members membershipState
	// fleet is the OSD registry, storage and device claims, owned by
	// osdFleet; see osdFleetState.
	fleet osdFleetState
	// extensions is the per-cluster state of the service packages, by kind,
	// and the lock that guards it; see extensionStore.
	extensions extensionStore
	// nets is the bridge state; see networkState for what guards each part.
	nets networkState
	// monStores is the owned MON store volumes, by MON name; see
	// monstore.State. It has no lock of its own: mu guards it. A MON started
	// with a store volume (WithMonitorStorage) publishes its record
	// before the volume is created, and the record stays until its store is
	// retired or Terminate releases it.
	//testdouble:nil-default-hook
	monStores monstore.State
	// runDir is the shared admin-socket run directory; see runDirState for
	// what guards each part.
	runDir runDirState
	// portLeases is the host-port reservations of host network mode; see
	// portLeaseState. It has no lock of its own: mu guards it.
	portLeases portLeaseState
	// boundary is the routed boundary of a cluster with zones, nil without
	// them. newCluster writes the pointer before the cluster is shared and
	// nothing replaces it; the boundary has its own leaf lock.
	boundary *zoneBoundary
	closed   bool

	// native is the native-command state and the cancellation and fencing of
	// its calls; see nativeCommands. Its state has its own leaf lock.
	native nativeCommands
	// faults holds the network delays, interruptions, pauses and CPU limits, and the
	// bookkeeping entries of the blocklist, full ratios, configuration, OSD
	// flag, MGR module and PG primary overrides, reserved or held; see
	// faultRegistry. It is guarded by mu, and terminate runs its undo through
	// faults.undo.
	faults faultRegistry
	// debugLevels admits one override.SetDebugLevel window per daemon and
	// option; it has its own leaf lock and is handed out only by
	// overrideHooks.DebugWindows. Terminate does not touch it.
	debugLevels debugLevelRegistry
	// daemonRunner replaces runContainer for AddMonitor and AddManager containers in tests.
	//testdouble:nil-default-hook
	daemonRunner func(context.Context, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)
	// monitorKiller replaces killMonitorProcess for a removed MON in tests.
	//testdouble:nil-default-hook
	monitorKiller func(context.Context, testcontainers.Container) error
}

// OSDContainer is one storage daemon backed by a sparse BlueStore file by
// default, or by process memory with OSDStorage.WithObjectStore(OSDMemStore).
// The file is container-local unless OSDStorage.WithInMemory or
// OSDStorage.WithVolume is selected.
// Stop/Start can be used for failure injection; OSDContainer.Remove drains and purges it.
type OSDContainer struct {
	testcontainers.Container
	ID         int
	owner      *Container
	nativeUUID string
	placement  OSDConfig
	// placementReady records successful bring-up and device-class assignment.
	// Cleanup ownership alone does not make a descriptor eligible for pools.
	placementReady bool
	// removing is set after removal admission, before fencing or draining.
	// A failed attempt keeps membership changes and detach blocked for retry.
	removing    bool
	purged      bool
	purgeIssued bool
	// detaching marks an OSD that OSDContainer.Detach fenced; detachRemoved marks
	// one whose container it removed. Both keep the OSD owned for retry.
	detaching, detachRemoved bool
	// image is the image the container was started from; it never changes, and
	// DetachedOSD.Reopen reuses it.
	image string
}

// resolveOptions applies the Ceph options among opts over the defaults for
// img and refuses a combination that Run cannot build. It runs before Run
// touches Docker; every refusal is an ErrInvalidRequest.
func resolveOptions(img string, opts []testcontainers.ContainerCustomizer) (options, error) {
	settings := options{
		osds: 2, monitors: 1, managers: 1, blockSize: 1 << 30, startupTimeout: 3 * time.Minute,
		essentialImage: img, publicAddress: "127.0.0.1",
	}
	for _, opt := range opts {
		if opt, ok := opt.(Option); ok {
			if err := opt(&settings); err != nil {
				return options{}, classify(ErrInvalidRequest, fmt.Errorf("configure ceph: %w", err))
			}
		}
	}
	if err := configureImages(&settings); err != nil {
		return options{}, invalidRequest("image set: %v", err)
	}
	if settings.hostAddressSet && !settings.hostNetwork {
		return options{}, invalidRequest("NetworkConfig.WithHostAddress requires WithHostNetwork")
	}
	if settings.hostNetwork && settings.managerPorts != nil {
		return options{}, invalidRequest("WithManagerPorts requires bridge mode: in host mode the managers listen on the host's ports")
	}
	if settings.hostNetwork && settings.separateClusterNetwork {
		return options{}, invalidRequest("NetworkConfig.WithSeparateClusterNetwork requires bridge mode")
	}
	if settings.messengerMode == MessengerV2Secure && (settings.messengerPolicy.Monitors != nil || settings.messengerPolicy.Managers != nil || settings.messengerPolicy.OSDs != nil) {
		return options{}, invalidRequest("NetworkConfig.WithMessengerPolicy cannot be combined with MessengerV2Secure, which fixes every connection mode")
	}
	if settings.addressFamily != AddressIPv4 && settings.hostNetwork {
		return options{}, invalidRequest("NetworkConfig.WithAddressFamily(%s) requires bridge mode", settings.addressFamily)
	}
	if settings.addressFamily != AddressDualStack && userConfigSets(settings.userConfig, dualStackOrderKey) {
		return options{}, invalidRequest("WithConfigFile sets %s, which requires NetworkConfig.WithAddressFamily(%s)", dualStackOrderKey, AddressDualStack)
	}
	if settings.addressFamily == AddressIPv4MappedIPv6 && settings.separateClusterNetwork {
		return options{}, invalidRequest("NetworkConfig.WithAddressFamily(%s) cannot be combined with NetworkConfig.WithSeparateClusterNetwork", settings.addressFamily)
	}
	if settings.monitorVolume && settings.addressFamily != AddressIPv4 {
		return options{}, invalidRequest("MonitorStorage.WithVolume requires IPv4 addresses: a replacement MON must bind the address the monmap pins, and only an IPv4 address is kept")
	}
	if settings.osdObjectStore == OSDMemStore && settings.osdMemorySize != 0 {
		return options{}, invalidRequest("OSDStorage.WithInMemory keeps BlueStore files in memory and cannot be combined with OSDMemStore")
	}
	if settings.osdVolumeStorage && (settings.osdMemorySize != 0 || settings.osdObjectStore == OSDMemStore) {
		return options{}, invalidRequest("OSDStorage.WithVolume requires classic BlueStore and cannot be combined with OSDStorage.WithInMemory")
	}
	if err := validateZones(settings); err != nil {
		return options{}, classify(ErrInvalidRequest, fmt.Errorf("configure ceph zones: %w", err))
	}
	if err := validateClock(settings); err != nil {
		return options{}, classify(ErrInvalidRequest, fmt.Errorf("configure ceph clock instrumentation: %w", err))
	}
	if !settings.poolDefaultsSet {
		settings.poolReplicas, settings.poolMinSize = min(2, settings.osds), 1
	}
	if err := prepareInitialComposition(&settings); err != nil {
		return options{}, classify(ErrInvalidRequest, fmt.Errorf("configure initial ceph topology: %w", err))
	}
	return settings, nil
}

// Run creates configurable MON, MGR and OSD containers for a disposable cluster.
// img supplies all roles unless WithImageOptions selects explicit role images
// with ImageOptions.WithImageSet, in which case img must be empty or the set's
// essential image. Run recognises the Option values among opts (every Ceph
// setting, including each grouped configuration value carried by its option
// function), applies and validates them before it creates anything, and passes
// all of opts, in argument order, to the first MON's container request after
// the module's own request options and before the messenger environment, the
// WithConfigFile file and the ownership label. An Option has no effect on that
// request, so a setting passed as one is never lost and never reaches a
// container.
// Images contain runtime tools; this module supplies cluster setup.
//
// Run resolves and validates the options, including local file reads, before
// checking ctx and starting the WithStartupTimeout timer. Bootstrap is bounded
// by both ctx and that timer. Run creates the owned
// bridge network (two with NetworkConfig.WithSeparateClusterNetwork) or checks
// the engine in host mode, starts MON a and records its configuration, admin
// keyring and Ceph version, adds the remaining MONs (and, with more than one,
// the separate CLI control container), starts the first MGR, registers and
// starts the OSDs and waits until they are up and in, then starts the
// remaining MGRs (the first stays active), waits for an available active MGR (or, with
// ClusterConfig.WithNoInitialManagers, for quorum and the OSDs), and finally
// creates the ClusterConfig.WithPools pools and the resources of the service
// options. Run does not wait for clean placement groups; call
// Observer.WaitForClean before client I/O.
//
// Contradictory options fail before any Docker resource exists, regardless of
// their order: a host address without WithHostNetwork; host networking with a
// separate cluster network or with an address family other than AddressIPv4;
// a Messenger policy with MessengerV2Secure; AddressIPv4MappedIPv6 with a
// separate cluster network; one field set by two carriers of the same group;
// no initial OSDs with initial pools or services; no initial managers with
// initial filesystems or gateways; a default CRUSH root or an initial pool
// that the initial layout cannot satisfy; and duplicate pool, filesystem or
// gateway names, including the pools a filesystem creates. In host mode Run
// fails with ErrHostNetworkUnavailable when the engine does not run Linux
// containers, the selected address is not assigned on the Docker host, or the
// test process cannot reach the first MON.
//
// The returned Container embeds the first MON's testcontainers.Container, so
// generic methods such as Exec, Logs, Host and MappedPort address MON a;
// Terminate is overridden and removes the whole cluster. A non-nil Container
// returned with an error owns every resource created so far and must still be
// terminated; register testcontainers.CleanupContainer before checking err.
//
//purpose:construction
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Container, error) {
	settings, err := resolveOptions(img, opts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, settings.startupTimeout)
	defer cancel()
	owner := uuid.NewString()
	clock, err := loadClockInterposer(ctx, settings, owner)
	if err != nil {
		return nil, err
	}
	c, err := newCluster(ctx, settings, owner)
	if c != nil {
		c.clock = clock
	}
	if err != nil {
		return c, err
	}
	if err := c.bootstrapFirstMonitor(ctx, opts); err != nil {
		return c, err
	}
	if err := c.configureDefaultCRUSHRoot(ctx); err != nil {
		return c, fmt.Errorf("configure default CRUSH placement: %w", err)
	}
	if err := c.applyMessengerPolicy(ctx); err != nil {
		return c, fmt.Errorf("apply messenger policy: %w", err)
	}
	if err := c.startInitialTopology(ctx); err != nil {
		return c, err
	}
	return c, nil
}

// newCluster builds the cluster value of Run: its bridges (unless it uses the
// host network), its startup identity and its shared run directory. A
// returned cluster owns whatever was created, also with an error, so that
// Terminate removes it. Run is its only caller.
func newCluster(ctx context.Context, settings options, owner string) (*Container, error) {
	var err error
	var nw *testcontainers.DockerNetwork
	if settings.hostNetwork {
		if err := checkHostNetworkEngine(ctx); err != nil {
			return nil, err
		}
	} else {
		nw, err = dockerbridge.NewFamily(ctx, settings.bridgeFamily())
	}
	c := &Container{settings: settings, nets: networkState{public: nw}, startup: newStartupIdentity(owner)}
	if err != nil {
		if nw == nil {
			return nil, classifyDocker(ctx, fmt.Errorf("create ceph network: %w", err))
		}
		return c, classifyDocker(ctx, fmt.Errorf("create ceph network: %w", err))
	}
	if settings.separateClusterNetwork {
		if c.nets.cluster, err = dockerbridge.NewFamily(ctx, settings.bridgeFamily()); err != nil {
			return c, classifyDocker(ctx, fmt.Errorf("create Ceph replication network: %w", err))
		}
		if c.nets.publicSubnet, c.nets.clusterSubnet, err = inspectNetworkSubnets(ctx, nw.Name, c.nets.cluster.Name, settings.addressFamily); err != nil {
			return c, err
		}
	} else if settings.addressFamily == AddressDualStack {
		// Without public_network, a dual-stack daemon cannot pick an address
		// of each family. The single bridge serves both planes.
		if c.nets.publicSubnet, c.nets.clusterSubnet, err = inspectNetworkSubnets(ctx, nw.Name, nw.Name, settings.addressFamily); err != nil {
			return c, err
		}
	}
	if settings.zones.enabled() {
		planes := map[NetworkPlane]string{PublicNetworkPlane: nw.Name}
		if c.nets.cluster != nil {
			planes[ClusterNetworkPlane] = c.nets.cluster.Name
		}
		if c.boundary, err = newZoneBoundary(ctx, settings.zones, owner, planes); err != nil {
			return c, classifyDocker(ctx, fmt.Errorf("start the zone boundary: %w", err))
		}
	}
	// create publishes before creating: an interrupted create may have committed,
	// and the generated volume name stays owned for removal by Terminate.
	if err := c.runDir.create(ctx); err != nil {
		return c, err
	}
	return c, nil
}

// bootstrapFirstMonitor starts the first MON as the cluster's embedded
// container and records what it bootstraps: the configuration, the Ceph
// version, the key-type option, the image and the admin keyring. Each
// record is written even with an error, so that a partial cluster reports
// what it got. Run is its only caller, before the cluster is returned.
func (c *Container) bootstrapFirstMonitor(ctx context.Context, opts []testcontainers.ContainerCustomizer) error {
	mon, err := c.runMonitor(ctx, c.settings.essentialImage, uuid.NewString(), opts...)
	if mon != nil {
		c.Container = mon
	}
	if err != nil {
		return fmt.Errorf("run ceph monitor: %w", err)
	}
	config, err := readFile(ctx, mon, "/etc/ceph/ceph.conf")
	c.bootstrap.recordConfig(config)
	if err != nil {
		return err
	}
	if err := c.recordCephVersion(ctx); err != nil {
		return err
	}
	keyTypeOption, err := detectKeyTypeOption(ctx, mon)
	c.startup.recordKeyTypeOption(keyTypeOption)
	if err != nil {
		return err
	}
	c.startup.recordFirstMonitorImage(containerImageID(ctx, mon))
	keyring, err := readFile(ctx, mon, "/etc/ceph/ceph.client.admin.keyring")
	c.bootstrap.recordKeyring(keyring)
	if err != nil {
		return err
	}
	return nil
}

// startInitialTopology brings a cluster whose first MON is configured to the
// composition Run was asked for: the other MONs, the MGRs and OSDs, their
// readiness, the requested pools and the registered services, in that order.
// A failure leaves what started owned for Terminate.
func (c *Container) startInitialTopology(ctx context.Context) error {
	for i := 1; i < c.settings.monitors; i++ {
		if _, err := c.AddMonitor(ctx, daemonName(i), c.settings.clockDaemonOption(daemonName(i))...); err != nil {
			return err
		}
	}
	if err := c.startInitialManagers(ctx); err != nil {
		return err
	}
	if err := c.startInitialOSDs(ctx); err != nil {
		return err
	}
	if err := c.finishInitialManagers(ctx); err != nil {
		return err
	}
	if err := c.waitForInitialDaemons(ctx); err != nil {
		return err
	}
	if err := c.checkDualStackAddresses(ctx); err != nil {
		return err
	}
	for _, pool := range c.settings.pools {
		if _, err := c.CreatePool(ctx, pool); err != nil {
			return err
		}
	}
	for _, service := range c.settings.services {
		if err := service.Start(ctx, c); err != nil {
			return err
		}
	}
	return nil
}

func (c *Container) waitForInitialDaemons(ctx context.Context) error {
	if c.settings.noInitialManagers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.waitForQuorum(ctx); err != nil {
			return fmt.Errorf("wait for ceph quorum without initial managers: %w", err)
		}
		// MON OSDMap state is available before the first MGR. Its captured UUIDs
		// and up/in flags do not rely on MGR-produced PG or health statistics.
		if err := clusterutil.Poll(ctx, func() (bool, error) {
			states, err := c.osdStates(ctx)
			if err != nil {
				return false, err
			}
			for _, state := range states {
				if !state.Up || !state.In {
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
			return fmt.Errorf("wait for initial OSDs without managers: %w", err)
		}
		return ctx.Err()
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		s, err := readStatus(ctx, c.conn().ceph)
		return s.MgrMap.Available, err
	}); err != nil {
		return fmt.Errorf("wait for ceph manager: %w", err)
	}
	return nil
}

// runContainer is testcontainers.Run returning only a real handle. Run
// returns a nil *DockerContainer when it fails before a container exists;
// as a testcontainers.Container that would be a non-nil interface holding a
// nil pointer, whose Logs and GetContainerID dereference it.
func runContainer(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	created, err := testcontainers.Run(ctx, image, opts...)
	if created == nil {
		return nil, err
	}
	return created, err
}

// runMonitor starts the first MON. It holds c.mu throughout, as every MON
// start does, so that its host-port leases and store record are published
// under the lock that Terminate takes.
func (c *Container) runMonitor(ctx context.Context, image, fsid string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.settings.monitorVolume {
		// The first generation of the store starts the MON.
		gens := c.monitorGenerations("a", func(ports []int) []testcontainers.ContainerCustomizer {
			return c.firstMonitorOptions(fsid, ports, opts)
		}, firstMonitorReady)
		mon, err := c.startMonitorStore(ctx, "a", image, gens)
		if err != nil {
			if refusal := bootstrapRefusal(ctx, mon); refusal != nil {
				return mon, refusal.with(ctx, err)
			}
			return mon, err
		}
		if c.settings.hostNetwork {
			// As below: validate the environment before MGR/OSD creation.
			return mon, verifyHostMonitor(ctx, c.settings.publicAddress, c.monStores.Store("a").Endpoint.Ports[0])
		}
		return mon, nil
	}
	create := func(ctx context.Context, ports []int) (testcontainers.Container, error) {
		return runContainer(ctx, image, append(c.firstMonitorOptions(fsid, ports, opts), c.startup.ownedLabel())...)
	}
	return c.startMonitorRetryingPorts(ctx, monitorPortStart{
		host: c.settings.hostNetwork,
		attempt: func(ctx context.Context) (testcontainers.Container, bool, error) {
			if !c.settings.hostNetwork {
				mon, err := create(ctx, nil)
				if err != nil {
					if refusal := bootstrapRefusal(ctx, mon); refusal != nil {
						return mon, false, refusal.with(ctx, err)
					}
				}
				return mon, false, err
			}
			mon, ports, started, err := c.startOnLeasedPorts(ctx, image, c.settings.publicAddress, create)
			if !started {
				return mon, false, err
			}
			if err == nil {
				// Validate the environment before MGR/OSD creation. A probe
				// failure is not a port conflict, so it is not retried.
				return mon, false, verifyHostMonitor(ctx, c.settings.publicAddress, ports[0])
			}
			if refusal := bootstrapRefusal(ctx, mon); refusal != nil {
				return mon, false, refusal.with(ctx, err)
			}
			return mon, true, err
		},
		discard: terminateLostPortsMonitor,
	})
}

// firstMonitorReady is the ready check of the first MON.
var firstMonitorReady = []string{"ceph", "--connect-timeout", "5", "status", "--format", "json"}

// firstMonitorOptions is the container recipe of the first MON: mon.sh with
// the bootstrap environment, its ready wait, the run directory, and either the
// reserved host ports (created, not started) or the kept bridge address, then
// the caller's options, the Messenger mode and the user configuration. ports is
// nil on a bridge.
func (c *Container) firstMonitorOptions(fsid string, ports []int, opts []testcontainers.ContainerCustomizer) []testcontainers.ContainerCustomizer {
	moduleOpts := []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("/bin/sh", "/tc/mon.sh"),
		testcontainers.WithCmd(),
		testcontainers.WithEnv(c.monitorEnvironment(fsid)),
		testcontainers.WithFiles(scriptFile("mon")),
		testcontainers.WithWaitStrategy(wait.ForExec(firstMonitorReady).WithStartupTimeout(c.settings.startupTimeout)),
	}
	moduleOpts = append(moduleOpts, c.runDir.mounts()...)
	if ports == nil {
		moduleOpts = append(moduleOpts, testcontainers.WithExposedPorts(c.settings.monitorExposedPorts()...), network.WithNetwork([]string{"ceph-mon"}, c.nets.public),
			keepMonitorAddress(c.nets.public.Name))
	} else {
		monEnv := c.settings.monitorPortEnvironment(ports)
		monEnv["CEPH_PUBLIC_ADDRESS"] = c.settings.publicAddress
		moduleOpts = append(moduleOpts, hostContainerCustomizer(c.settings.publicAddress), testcontainers.WithNoStart(),
			testcontainers.WithEnv(monEnv))
	}
	moduleOpts = append(moduleOpts, opts...)
	if env := c.settings.messengerEnvironment(); env != nil {
		moduleOpts = append(moduleOpts, testcontainers.WithEnv(env))
	}
	if len(c.settings.userConfig) > 0 {
		moduleOpts = append(moduleOpts, testcontainers.WithFiles(textFile(userConfigPath, renderUserConfig(c.settings.userConfig), 0o644)))
	}
	moduleOpts = append(moduleOpts, c.clockFiles("a", false)...)
	if ports != nil {
		moduleOpts = append(moduleOpts, hostContainerCustomizer(c.settings.publicAddress), testcontainers.WithNoStart())
	}
	return append(moduleOpts, c.quorumMember("mon.a"))
}

// monitorEnvironment returns the mon.sh variables of the first MON:
// bootstrap settings, address family, networks and Cephx. Run adds the
// Messenger mode's variables after the caller's options.
func (c *Container) monitorEnvironment(fsid string) map[string]string {
	env := map[string]string{
		"CEPH_FSID": fsid, "CEPH_OSD_BLOCK_SIZE": strconv.FormatInt(c.settings.blockSize, 10),
		"CEPH_OSD_OBJECTSTORE": string(c.settings.objectStore()),
		"CEPH_POOL_SIZE":       strconv.Itoa(c.settings.poolReplicas), "CEPH_POOL_MIN_SIZE": strconv.Itoa(c.settings.poolMinSize),
		"CEPH_PUBLIC_NETWORK": c.nets.publicSubnet, "CEPH_CLUSTER_NETWORK": c.nets.clusterSubnet,
		addressFamilyEnvironment: c.settings.addressFamily.String(),
	}
	maps.Copy(env, c.settings.auth.environment())
	return env
}

// monitorJoinEnvironment returns the mon-join.sh variables of a later MON.
func (o options) monitorJoinEnvironment(name string) map[string]string {
	env := map[string]string{"CEPH_MON_ID": name, addressFamilyEnvironment: o.addressFamily.String()}
	maps.Copy(env, o.messengerEnvironment())
	return env
}

// WithClient connects another container to Ceph and copies its admin credentials.
// These privileged, ephemeral credentials are for trusted test containers only.
// Caller owns and terminates that container before terminating the cluster.
// The options customize the container's ceph.conf.
// WithZoneConfig requires Container.WithZone after this option. Omitting it
// fails enrollment after start with ErrInvalidRequest. Keep and terminate
// the live container returned alongside the error.
//
// It copies the bootstrap /etc/ceph/ceph.conf and
// /etc/ceph/ceph.client.admin.keyring into the container and joins it to the
// cluster's public network (the host network in host mode). The container must
// already contain the Ceph clients it uses; WithClient installs nothing, and
// ceph.DefaultImage or ClusterFacts.Images.Client work for CLI and Python
// clients. Combine it with WithIdleEntrypoint for a container driven with
// Exec. Ceph clients connect directly to the OSD addresses the MONs advertise,
// which in bridge mode are container addresses, so a process on the Docker
// host cannot reach RADOS, RBD or CephFS through the MON's mapped port alone;
// use a WithClient container or WithHostNetwork on Linux.
//
//purpose:handoff
func (c *Container) WithClient(opts ...ClientContainerOptions) testcontainers.CustomizeRequestOption {
	attach := c.adminClient(opts...)
	return func(req *testcontainers.GenericContainerRequest) error {
		if err := attach(req); err != nil {
			return err
		}
		return c.zoneAttachment()(req)
	}
}

// adminClient attaches a container of the module's own with the admin keyring.
func (c *Container) adminClient(opts ...ClientContainerOptions) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		config, keyring := c.bootstrap.clones()
		config, err := clientContainerConfig(config, opts)
		if err != nil {
			return err
		}
		if err := c.attachClientNetwork(req); err != nil {
			return err
		}
		return testcontainers.WithFiles(
			textFile("/etc/ceph/ceph.conf", config, 0o644),
			textFile("/etc/ceph/ceph.client.admin.keyring", keyring, 0o600),
		)(req)
	}
}

// attachClientNetwork attaches a client container to the cluster: the host
// network of a host-network cluster, the cluster network otherwise.
func (c *Container) attachClientNetwork(req *testcontainers.GenericContainerRequest) error {
	if c.settings.hostNetwork {
		return hostContainerCustomizer(c.settings.publicAddress).Customize(req)
	}
	return network.WithNetworkName(nil, c.staticFacts().NetworkName)(req)
}

// Ceph runs the Ceph CLI in the control container with --connect-timeout 5 and
// returns its standard output. Arguments are passed directly, without shell
// interpolation. Use --format json for machine-readable responses. A non-zero
// exit returns the standard output with a *NativeFailure (exit code, the errno
// Ceph reported and its reason without log lines, keys redacted);
// errors.Is(err, fs.ErrNotExist) holds for ENOENT. When no MON answers within
// 5 seconds the CLI exits before it sends the command, and Ceph connects again
// until a MON answers, ctx ends or a minute has passed, so a stalled or
// electing MON delays the command instead of failing it, and the command runs
// once.
//
//purpose:native
func (c *Container) Ceph(ctx context.Context, args ...string) ([]byte, error) {
	return c.conn().ceph(ctx, args...)
}

// startService registers partial failures too, so callers can always terminate
// the cluster after a failed RGW/MDS bootstrap.
func (c *Container) startService(ctx context.Context, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	if strings.TrimSpace(image) == "" {
		return nil, invalidRequest("image is required for service %s", name)
	}
	if c.members.roster.hasService(name) {
		return nil, fmt.Errorf("ceph service %s already started", name)
	}
	if !c.bootstrap.isComplete() {
		return nil, errors.New("ceph cluster bootstrap is incomplete")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	// The caller's options follow the quorum zone, so a WithZone among them
	// places the daemon in another zone.
	moduleOpts := append([]testcontainers.ContainerCustomizer{c.adminClient(), c.quorumMember(name)}, opts...)
	moduleOpts = append(moduleOpts, c.startup.ownedLabel())
	ctr, err := runContainer(ctx, image, moduleOpts...)
	if ctr != nil {
		c.members.roster.setService(name, ctr)
	}
	if err != nil {
		return ctr, fmt.Errorf("run ceph %s: %w", name, err)
	}
	return ctr, nil
}

// Terminate removes all owned daemons before removing the isolated network.
// It also works on a partially initialized cluster returned by Run. The whole
// cluster is discarded, so each container gets 2 seconds instead of Docker's
// 10 seconds to stop before it is killed; a StopTimeout option
// passed by the caller still takes precedence. From its start, also when it
// then fails, Terminate refuses new native commands and cancels the running
// ones, including the command of an rgw.Gateway.Admin call.
//
// It first undoes the faults the cluster tracks, in this order: network
// shaping (delays, loss and rate limits), owned block I/O faults, network
// interruptions, container pauses, clock offsets and CPU limits. It then
// releases host port reservations, stops services (RGW, MDS) before OSDs,
// removes every owned daemon and helper container, the OSD storage volumes and
// the shared admin-socket run volume, and finally the owned networks. Every
// container the cluster creates carries the org.testcontainers.ceph.cluster
// label with the cluster's ID, and Terminate also removes a labelled container
// it has no handle for, as Docker can create one when the reply to a create
// request was lost. A failed cleanup can be retried; an endpoint that cannot be
// restored keeps its network for the retry. Containers the caller attached with
// WithClient or ClientConfig.WithIdentity are the caller's: terminate them
// first, because Docker cannot remove a network that still has attached
// containers (with testcontainers.CleanupContainer, register the cluster first).
//
//purpose:lifetime
func (c *Container) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	return c.terminate(ctx, opts...)
}

func (c *Container) terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	opts = append([]testcontainers.TerminateOption{testcontainers.StopTimeout(terminationStopTimeout)}, opts...)
	// Refuse and cancel native commands before waiting for the mutex: an
	// rgw.Gateway.Admin call holds it while its command runs, and returns
	// once that command is stopped.
	c.native.cancelAll()
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	c.closed = true
	// Undo faults in the phases of faultPhases: network shaping first, with
	// c.mu released around each Restore, while its helpers and targets still
	// run; then owned block I/O faults, also with c.mu released, before a
	// daemon is stopped or its device released; then interruptions of
	// caller-owned clients and owned daemons before any network is removed;
	// then pauses, because a frozen process cannot handle the stop signal
	// until it is thawed; then clock offsets, whose restoration measures the
	// thawed daemon; then CPU limits, whose restoration reads the thawed
	// target's cgroup. A failed undo remains retryable through its handle.
	errs, blockedNetworks := c.faults.undo(ctx, &c.mu)
	// Stop native commands while their containers still run. Those that
	// stay unconfirmed are retried after the teardown, which ends the ones in
	// the cluster's own containers.
	_ = c.native.stopAll(ctx)
	// The routes live in the daemons' namespaces and the routers on the
	// bridges: release the boundary while both still exist.
	boundaryErrs, retainedAgents := c.boundary.close(ctx)
	errs = append(errs, boundaryErrs...)
	errs = append(errs, c.portLeases.release(ctx)...)
	// Stop gateways and metadata servers while their backing OSDs are alive.
	errs = append(errs, c.monitorTopology().terminateServices(ctx, opts)...)
	errs = append(errs, c.osdFleet().terminateOSDs(ctx, opts)...)
	memoryErr := c.fleet.stores.releaseMemory(ctx, c.fleet.osdHandles.count() == 0)
	volumeErr := c.fleet.stores.releaseVolume(ctx, c.fleet.osdHandles.count() == 0)
	errs = append(errs, c.monitorTopology().terminateMembers(ctx, opts)...)
	// The added and the primary MON containers are the users of the MON store
	// volumes; release the stores whose attachment is gone.
	monStoreErr := c.monStores.ReleaseStores(ctx)
	if err := c.controlPlane.terminate(ctx, opts...); err != nil {
		errs = append(errs, err)
	}
	if err := c.toolkit.lock(ctx); err != nil {
		errs = append(errs, err)
	} else {
		if client := c.toolkit.current(); client != nil {
			if err := client.Terminate(ctx, opts...); !onlyMissingHostResource(err) {
				errs = append(errs, err)
			} else {
				c.toolkit.clear()
			}
		}
		c.toolkit.unlock()
	}

	scanErr := c.startup.removeLabeledContainers(ctx, retainedAgents)
	errs = append(errs, scanErr)
	// The removed containers can include a storage user whose create reply
	// was lost, such as an OSD or an owned storage helper.
	memoryErr = c.fleet.stores.retryMemory(ctx, memoryErr, c.fleet.osdHandles.count() == 0)
	volumeErr = c.fleet.stores.retryVolume(ctx, volumeErr, c.fleet.osdHandles.count() == 0)
	monStoreErr = c.monStores.RetryStores(ctx, monStoreErr)
	errs = append(errs, memoryErr, volumeErr, monStoreErr,
		c.fleet.deviceClaims.settle(scanErr == nil && c.startup.ownerID() != ""))
	if err := c.runDir.release(ctx); err != nil {
		errs = append(errs, err)
	}
	errs = append(errs, c.nets.removeBridges(ctx, blockedNetworks)...)
	errs = append(errs, c.native.stopAll(ctx)...)
	return errors.Join(errs...)
}

// A gracefully stopping MDS otherwise waits about five seconds; data in a
// terminated cluster is never read again.
const terminationStopTimeout = 2 * time.Second

func scriptFile(name string) testcontainers.ContainerFile {
	data, err := scripts.ReadFile("internal/scripts/" + name + ".sh")
	if err != nil {
		panic(err)
	} // Only embedded, compile-time-known paths are used.
	return textFile("/tc/"+name+".sh", data, 0o755)
}

func textFile(path string, data []byte, mode int64) testcontainers.ContainerFile {
	return clusterutil.TextFile(path, data, mode)
}

func readFile(ctx context.Context, ctr testcontainers.Container, path string) ([]byte, error) {
	r, err := ctr.CopyFileFromContainer(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	defer func() { _ = r.Close() }()
	return io.ReadAll(r)
}

// command runs args in ctr and returns its standard output. A nonzero exit
// returns the output with a *NativeFailure; a program that the image lacks
// is ErrImageCapability, and a failure of Docker is ErrEnvironmentUnavailable
// unless ctx ended or the container is gone or stopped. A ceph CLI that no
// MON answered within its --connect-timeout connects again; see
// reconnectCeph.
func command(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error) {
	if ctr == nil {
		return nil, invalidRequest("ceph control container is unavailable")
	}
	return reconnectCeph(ctx, args, func() ([]byte, error) { return commandOnce(ctx, ctr, args...) })
}

func commandOnce(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error) {
	exitCode, reader, err := ctr.Exec(ctx, args)
	if err != nil {
		return nil, classifyDispatched(ctx, fmt.Errorf("exec %s: %w", args[0], err))
	}
	var stdout, stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, reader); err != nil {
		return nil, classifyDispatched(ctx, fmt.Errorf("read %s output: %w", args[0], err))
	}
	if exitCode != 0 {
		if (exitCode == 126 || exitCode == 127) && strings.HasPrefix(strings.TrimSpace(stdout.String()+stderr.String()), dockerExecFailed) {
			return nil, &OperationError{Kind: ErrImageCapability, Capability: args[0],
				Err: fmt.Errorf("the container cannot run %s: it is missing or not executable", args[0])}
		}
		return stdout.Bytes(), nativeFailure(args[0], exitCode, stdout.Bytes(), stderr.Bytes())
	}
	return stdout.Bytes(), nil
}

// The ceph CLI connects again for at most cephConnectWait, pausing
// cephConnectPause between attempts; tests shorten both.
var (
	cephConnectWait  = time.Minute
	cephConnectPause = time.Second
)

// reconnectCeph runs a ceph CLI command with run, and runs it again while no
// MON answered its connection within --connect-timeout. The CLI then exits
// before it sends the command, so nothing was sent: a MON that stalls, as on
// a runner whose storage pauses for longer than that timeout, or an election
// delays the command instead of failing it. The attempts end with ctx, which
// a call that ends this way matches, or after cephConnectWait, which returns
// the last failure.
func reconnectCeph(ctx context.Context, args []string, run func() ([]byte, error)) ([]byte, error) {
	reconnect := len(args) > 0 && args[0] == "ceph" && slices.Contains(args, "--connect-timeout") &&
		!slices.Contains(args, "-h") && !slices.Contains(args, "--help")
	until := time.Now().Add(cephConnectWait)
	for {
		out, err := run()
		var failure *NativeFailure
		if !reconnect || !errors.As(err, &failure) || !cephConnectTimedOut(failure) || !time.Now().Before(until) {
			return out, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%s: no MON answered the connection before the context ended: %w", args[0], ctx.Err())
		case <-time.After(cephConnectPause):
		}
	}
}

// cephConnectTimeouts are the whole error outputs of a ceph CLI whose
// connection to the MONs timed out before it sent its command: the expiry of
// --connect-timeout, which bounds only run_in_thread(cluster_handle.connect),
// a connection that librados reports as interrupted, and librados's own
// connection timeout.
var cephConnectTimeouts = []string{
	"timed out",
	"Cluster connection interrupted or timed out",
	"[errno 110] RADOS timed out (error connecting to the cluster)",
}

// cephConnectTimedOut reports a ceph CLI that gave up connecting to the MONs
// and exited 1 without sending its command. Only those exact outputs count:
// a reply to a command that the CLI sent, such as "Error EPERM: ...", names
// an errno, and another connection error, such as a missing keyring, does
// not pass by waiting.
func cephConnectTimedOut(failure *NativeFailure) bool {
	return failure.Program == "ceph" && failure.ExitCode == 1 && failure.Errno == "" &&
		slices.Contains(cephConnectTimeouts, failure.Reason)
}

// dockerExecFailed starts the output of an exec whose program the runtime
// could not start.
const dockerExecFailed = "OCI runtime exec failed"

// classifyDispatched classifies a failed Docker call that may have started a
// native command, such as an exec whose final inspection failed after the
// command ran. Its effect is unknown, so a container that is gone or stopped
// is no refused request: that error stays unclassified. A call that ctx
// ended matches ctx's error, and any other failure is the engine's.
func classifyDispatched(ctx context.Context, err error) error {
	if err != nil && ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) &&
		(errdefs.IsNotFound(err) || errdefs.IsConflict(err)) {
		return err
	}
	return classifyDocker(ctx, err)
}

// classifyDocker classifies a failed Docker call: a call that ctx ended stays
// unclassified and matches ctx's error, a container that is gone or not
// running is a refused request, and anything else is the engine's failure.
func classifyDocker(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil && !errors.Is(err, ctx.Err()):
		// A transport that ctx closed may fail without wrapping its error.
		return fmt.Errorf("%w: %w", err, ctx.Err())
	case ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		return err
	case errdefs.IsNotFound(err) || errdefs.IsConflict(err):
		return classify(ErrInvalidRequest, err)
	}
	return classify(ErrEnvironmentUnavailable, err)
}
