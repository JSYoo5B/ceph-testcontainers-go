package mirror

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Mode selects the per-image replication mechanism, independently of
// the pool/namespace scope. Image scope enables images explicitly; pool scope
// automatically enrolls images carrying the journaling feature.
type Mode string

const (
	// ModeSnapshot copies the image to the destination at each mirror
	// snapshot. Enabling an image creates the first one; later changes need
	// rbd mirror image snapshot or a snapshot schedule.
	ModeSnapshot Mode = "snapshot"
	// ModeJournal journals every write on the source and replays it on the
	// destination. It needs the exclusive-lock feature and uses no mirror
	// snapshots.
	ModeJournal Mode = "journal"
)

// Option carries the Config of a mirror to Run. It is not a container
// customization: its Customize does nothing, so it never reaches a daemon.
type Option struct{ config Config }

// Customize implements testcontainers.ContainerCustomizer.
func (Option) Customize(*testcontainers.GenericContainerRequest) error { return nil }

// WithConfig is the grouped option function that carries config to Run. Run
// takes exactly one.
//
//purpose:construction
func WithConfig(config Config) Option { return Option{config: config} }

// Config connects two existing clusters through destination-side
// rbd-mirror daemons. Both clusters must already contain an initialized RBD Pool.
// SourceSite and DestinationSite default to "source" and "destination".
//
// Pool is the same pool name on both clusters, replicated and initialized for
// RBD on both, without namespace or option syntax: it must not start with -
// or contain /, a space, a tab, CR or LF. Site names must differ, must
// not start with -, and are cluster-wide: every fixture that touches a cluster
// uses the same name for it. Namespace names use letters, digits, _, . and -
// and must not start with . or -. A negative DaemonCount, and NoInitialDaemons
// with a DaemonCount above zero, are rejected; together with an already
// cancelled context they are refused before any cluster inspection, container
// start or customizer call.
type Config struct {
	// Timing selects qualified startup-only daemon timing for this fixture.
	Timing          TimingProfile
	Source          *ceph.Container
	Destination     *ceph.Container
	Pool            string
	SourceSite      string
	DestinationSite string
	// Scope defaults to image. Pool scope automatically mirrors every journaled
	// image in the selected namespace, including existing images.
	Scope Scope
	// Each empty namespace means the unnamed default namespace. Both named
	// namespaces must already exist; they are never created or removed here.
	// Different names, including named/default pairs, are mapped explicitly.
	SourceNamespace, DestinationNamespace string
	// Mode defaults to snapshot for image scope and journal for pool scope.
	// Pool scope supports journal only; it never creates mirror checkpoints.
	Mode Mode
	// DaemonCount defaults to one. Multiple daemons share the pool's receiving
	// peer and participate in Ceph's native leader election and image assignment.
	DaemonCount int
	// NoInitialDaemons configures policies and the receiving peer without
	// starting a mirror daemon. DaemonCount must be zero. AddDaemon starts
	// processes explicitly later; DaemonCount=0 otherwise still defaults to one.
	NoInitialDaemons bool
}

// Container is the fixture that Run returns. It owns a cohort of rbd-mirror
// daemons, which may be empty, and its setup CLI containers, not the Ceph
// clusters. The embedded testcontainers.Container is the initial daemon's
// handle only: it is nil with Config.NoInitialDaemons until the first
// AddDaemon, its Stop and Start affect only that daemon, and removing that
// daemon clears it without assigning another. Use Daemons for current
// membership. Terminate removes all owned runtime containers, including
// partially created or previously removed daemons.
//
// The typed methods serialize on the fixture's lock, so they do not interleave
// on one fixture; the waits release it between polls. SourceRBD and
// DestinationRBD do not take the lock: they are the way to run what the fixture
// does not wrap (promote, demote, resync, mirror snapshots, peer inspection and
// removal, extra namespace policies). Such commands are the caller's own native
// writes; the typed methods detect and refuse changes to the policies captured
// at setup.
type Container struct {
	testcontainers.Container
	// pair is the mirrored source/destination pair, its setup clients and the
	// native pool and policy identities captured for it.
	pair rbdMirrorPair
	// receiver is the destination's receiving peer identity.
	receiver rbdReceiverPeer
	// roster is the daemon membership and how a new daemon is launched.
	roster rbdDaemonRoster
	owned  multicluster.Resources
	mu     sync.Mutex
	closed bool
}

// rbdMirrorPair is the source/destination pair a fixture mirrors. The config
// and setup clients are fixed once setup has started them; the identities are
// captured during setup, and later operations refuse a pair whose native pools
// or policies no longer match them. Its methods run while the caller holds
// Container.mu, or during setup before the fixture is shared.
type rbdMirrorPair struct {
	config                          Config
	sourceClient, destinationClient testcontainers.Container
	poolIdentities                  *rbdMirrorPoolIdentities
	policyIdentities                *rbdMirrorPolicyIdentities
	// legacyCLI marks the setup clients whose rbd has no --remote-namespace,
	// and legacyClusters the clusters whose client toolkit's rbd has none.
	legacyCLI      map[testcontainers.Container]bool
	legacyClusters map[*ceph.Container]bool
}

// rbdReceiverPeer is the destination's receiving peer as setup recorded it:
// both clusters' identities, the peer and its generation, which Rebootstrap
// advances, and whether setup completed. It is guarded by Container.mu.
type rbdReceiverPeer struct {
	clusters       *rbdReceiverClusterIdentities
	peer           *rbdReceiverPeerIdentity
	generation     uint64
	setupConfirmed bool
}

// rbdDaemonRoster is the fixture's daemon membership and the launch settings
// every new daemon shares. The first daemon added is the initial one, which
// also backs the fixture's embedded container. It is guarded by Container.mu.
type rbdDaemonRoster struct {
	image       string
	opts        []testcontainers.ContainerCustomizer
	daemons     []*Daemon
	initialName string
	// receiverInstances holds every native instance ID that a receiver
	// observation read from one of the daemons, for any scope and process run.
	// Ceph does not reuse them, so each stays owned while the native membership
	// still lists a stopped or restarted run. It is kept here because Daemon is
	// exported and must stay comparable.
	receiverInstances map[string]bool
}

// Daemon is one destination-side rbd-mirror process. Every daemon has
// a distinct Ceph user; receiving peer credentials remain in the destination's
// config-key store. Stop and Start retain its identity and native pool state.
type Daemon struct {
	testcontainers.Container
	// DaemonName is the name inside the fixture: a, b, ... or the
	// AddDaemon name.
	DaemonName string
	// ClientName is the daemon's own Cephx user on the destination,
	// client.rbd-mirror.tc-<uuid>.
	ClientName                                                  string
	owner                                                       *Container
	mu                                                          sync.Mutex
	terminated                                                  bool
	receiverHandle                                              testcontainers.Container
	receiverContainerID, receiverClientName, receiverDaemonName string
	receiverStartupConfirmed                                    bool
}

// DaemonStatus is the native daemon admin socket's pool membership and
// election state. A running container can report no pool replayers until Ceph
// completes discovery; callers must inspect the intended pool and peer.
type DaemonStatus struct {
	PoolReplayers []PoolReplayerStatus `json:"pool_replayers"`
}

// PoolReplayerStatus describes one pool/peer replayer. Image replay is
// distributed among instances; being a pool leader does not mean replaying all
// images locally.
//
// Peer is the native peer description, such as "uuid: <uuid> cluster: source
// client: client.rbd-mirror-peer". Status decodes only these pool-level
// fields on every release; the admin socket of Ceph 19 lists named namespaces
// by name only.
type PoolReplayerStatus struct {
	Pool             string   `json:"pool"`
	Peer             string   `json:"peer"`
	State            string   `json:"state"`
	InstanceID       string   `json:"instance_id"`
	LeaderInstanceID string   `json:"leader_instance_id"`
	Leader           bool     `json:"leader"`
	Instances        []string `json:"instances"`
}

// Status queries native rbd-mirror election state through this daemon's admin
// socket. It fails when the process is stopped or its socket is unavailable.
// Status does not verify peer identity or cohort readiness. Use ReceiverStatus for those checks.
//
//purpose:observation
func (d *Daemon) Status(ctx context.Context) (*DaemonStatus, error) {
	if d == nil || d.Container == nil {
		return nil, servicehook.Invalid(errors.New("RBD mirror daemon is unavailable"))
	}
	status, err := rbdSetupRead.daemonStatus(ctx, d.Container, "read status")
	if err != nil {
		return nil, fmt.Errorf("RBD mirror daemon %s: %w", d.DaemonName, err)
	}
	return status, nil
}

// Terminate removes this daemon's container. Successful removals are remembered
// so fixture cleanup does not repeat hooks; failed removals remain retryable.
// Peer, CephX and image configuration belongs to the disposable clusters.
//
//purpose:condition,lifetime
func (d *Daemon) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if d == nil {
		return nil
	}
	return multicluster.TerminateOnce(ctx, &d.mu, &d.terminated, d.Container, opts...)
}

// Run enables the selected scope on both pool/namespaces, imports a receiving
// peer into the destination, and starts the configured initial daemons connected
// to both clusters. Use ReceiverStatus to verify the receiving cohort.
// NoInitialDaemons retains setup without launching a daemon.
// A new peer is rx-only; an existing tx-only peer becomes rx-tx so creating a
// reverse link preserves the transmission already used by the first link.
// img is the mirror daemon image and is required: it must meet the rbd-aux (or
// all) role requirements, including rbd-mirror, the rbd and ceph CLIs and the
// common utilities, and is refused when it is selected for another role and
// neither cluster selects it for RBDAux (for example its essential image). Use the destination's RBDAux image
// for the mirror daemons. Setup clients use their own cluster's Client image.
// ceph.FactsOf returns the snapshot containing each cluster's ImageSet. Pass the Config
// through exactly one WithConfig among opts. Enable each intended source
// image through EnableImage or the RBD CLI in image scope. Pool scope
// automatically enrolls journal-enabled images. Snapshot images need subsequent
// mirror checkpoints; journal images replay writes without mirror snapshots.
//
// Timing.JournalPolling applies only to owned daemon startup. The actual
// daemon release and effective option are checked after startup; a failure
// returns the partial fixture for cleanup. NoInitialDaemons defers these
// checks until AddDaemon. The startup flag takes precedence over local and
// central settings and lasts until that daemon is terminated.
//
// The caller must Terminate a non-nil result even when setup returns an error.
// Terminate removes runtime containers but leaves mirroring mode, peer and auth
// configuration in the disposable clusters; it never destroys pools or data.
// The other customizers apply to the daemon only and must preserve its
// networking, Ceph configuration, credentials and entrypoint.
// Both clusters must use the same network mode. Host-mode clusters share the
// Docker host namespace; bridge-mode daemons attach to both cluster networks.
// Initial daemon names are a through z, then node-27 and onward. A process's
// socket readiness does not guarantee pool discovery or leader convergence;
// Daemon.Status reads one socket without confirming the peer or cohort.
// Use ReceiverStatus to check the expected receiver cohort and peer.
// Named namespace setup initializes a disabled default namespace as init-only
// (in image mode on Ceph 19, which has no init-only), preserving an existing
// active default policy. Existing target scope, remote namespace mapping and
// configured site names must match; this method does not silently reconfigure
// them. Site names are cluster-wide and must agree across links. External
// pool/namespace/mirror edits must not race setup; native named namespaces
// have no separate generation. Quiesce existing writers before
// enabling pool scope. PolicyStatus reports the current native mapping.
// Successful setup captures default/selected namespace mirror UUIDs, scopes and
// mappings. Later typed mutations reject replacement or changed policies.
//
// Run checks the context and DaemonCount first, inspects both clusters, then
// validates the remaining configuration before it changes either cluster,
// checks that Pool is replicated on both and that the named namespaces exist,
// records the native pool IDs, starts one setup CLI container per cluster
// (each also attached to the other cluster's network), enables the selected
// policies, creates a bootstrap token on the source (rbd mirror pool peer bootstrap
// create), imports it on the destination as the receiving peer and starts the
// initial daemons, each with its own destination Cephx user
// client.rbd-mirror.tc-<uuid> (mon 'profile rbd-mirror' osd 'profile rbd').
//
// A non-replicated metadata pool or a missing named namespace returns
// ceph.ErrInvalidRequest before setup changes either cluster.
//
// On Ceph 19 (Squid) a different SourceNamespace and DestinationNamespace
// cannot be mapped. Its rbd-mirror, cls_rbd and librbd lack remote namespace
// mapping and rbd has no --remote-namespace. Run fails before
// any change with ceph.ErrUnsupported, and the *ceph.OperationError names the
// side whose rbd lacks the option (a cluster, with its version and client
// toolkit, or a setup client). A backported image that has the option maps
// namespaces. On Squid the fixture also reads each mirror UUID from the
// mirror_uuid omap key of the rbd_mirroring object, because rbd mirror pool
// info does not print it.
//
//purpose:construction
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Container, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("configure RBD mirror: %w", err)
	}
	carrier, opts, err := multicluster.SplitConfig[Option]("RBD mirror", "WithConfig", opts)
	if err != nil {
		return nil, err
	}
	config, image := carrier.config, img
	if _, err := multicluster.NormalizeInitialMirrorDaemonCount(config.DaemonCount, config.NoInitialDaemons); err != nil {
		return nil, servicehook.Invalid(fmt.Errorf("configure RBD mirror: RBD %w", err))
	}
	if err := multicluster.ValidatePair(ctx, image, config.Source, config.Destination); err != nil {
		return nil, fmt.Errorf("configure RBD mirror: %w", err)
	}
	if err := multicluster.RequireRoleImage(image, multicluster.RoleRBDAux, config.Source, config.Destination); err != nil {
		return nil, fmt.Errorf("configure RBD mirror daemon image: %w", err)
	}
	config, err = normalizeRBDMirrorConfig(config)
	if err != nil {
		return nil, servicehook.Invalid(fmt.Errorf("configure RBD mirror: %w", err))
	}
	sourceFacts, err := ceph.FactsOf(config.Source)
	if err != nil {
		return nil, err
	}
	destinationFacts, err := ceph.FactsOf(config.Destination)
	if err != nil {
		return nil, err
	}
	sourceImage, destinationImage := sourceFacts.Images.Client, destinationFacts.Images.Client
	if sourceImage == "" || destinationImage == "" {
		return nil, servicehook.Invalid(fmt.Errorf("RBD mirror setup requires both client images"))
	}
	receiverClusters, err := captureRBDReceiverClusters(ctx, config)
	if err != nil {
		return nil, err
	}
	identities, err := preflightRBDMirrorPools(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("preflight RBD mirror pools/namespaces: %w", err)
	}
	mirror := &Container{pair: rbdMirrorPair{config: config, poolIdentities: identities}, roster: rbdDaemonRoster{image: image, opts: slices.Clone(opts)}, receiver: rbdReceiverPeer{clusters: receiverClusters}}
	sourceClient, err := multicluster.RunClient(ctx, sourceImage, config.Source, destinationFacts.NetworkName, &mirror.owned, config.Destination)
	if err != nil {
		return mirror, fmt.Errorf("run source RBD setup client: %w", err)
	}
	mirror.pair.sourceClient = sourceClient
	destinationClient, err := multicluster.RunClient(ctx, destinationImage, config.Destination, sourceFacts.NetworkName, &mirror.owned, config.Source)
	if err != nil {
		return mirror, fmt.Errorf("run destination RBD setup client: %w", err)
	}
	mirror.pair.destinationClient = destinationClient
	if err := mirror.pair.detectNamespaceMapping(ctx); err != nil {
		return mirror, err
	}
	if err := mirror.pair.provisionPolicies(ctx); err != nil {
		return mirror, err
	}
	if err := mirror.rebootstrap(ctx, nil); err != nil {
		return mirror, err
	}

	for index := range config.DaemonCount {
		if _, err := mirror.AddDaemon(ctx, multicluster.InitialMirrorDaemonName(index)); err != nil {
			return mirror, err
		}
	}
	if err := ctx.Err(); err != nil {
		return mirror, fmt.Errorf("confirm RBD mirror construction: %w", err)
	}
	mirror.receiver.setupConfirmed = true
	return mirror, nil
}

// Daemons returns a membership snapshot of this fixture's current daemons,
// including stopped containers. It does not discover daemons owned by another
// fixture, even if they replay the same pool.
// It blocks while another fixture operation holds the mirror.
//
//purpose:observation
func (m *Container) Daemons() []*Daemon {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.roster.sorted()
}

// AddDaemon adds another process using the existing receiving peer, without
// rebootstrap or image mutation. Construction customizers apply to every daemon;
// opts are appended for this daemon only. A non-nil result on error is tracked
// for Daemon.Remove or fixture Terminate, including partial startup failures.
//
// name is 1 to 63 ASCII letters, digits, _ or -, not starting with -, and
// unique within the fixture. Startup waits up to one minute for the daemon's
// admin socket. After NoInitialDaemons, the first AddDaemon that returns a
// non-nil daemon becomes the embedded initial-daemon handle.
//
//purpose:construction,condition
func (m *Container) AddDaemon(ctx context.Context, name string, opts ...testcontainers.ContainerCustomizer) (*Daemon, error) {
	if m == nil {
		return nil, servicehook.Invalid(errors.New("RBD mirror fixture is unavailable"))
	}
	if err := validateRBDMirrorDaemonName(name); err != nil {
		return nil, err
	}
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return nil, err
	}
	defer m.mu.Unlock()
	if m.closed || m.pair.sourceClient == nil || m.pair.destinationClient == nil || m.pair.config.Destination == nil {
		return nil, unavailableFixture()
	}
	if m.roster.named(name) {
		return nil, servicehook.Invalid(fmt.Errorf("RBD mirror daemon %q already exists", name))
	}
	if err := m.pair.checkPolicyIdentities(ctx); err != nil {
		return nil, err
	}
	clientName := "client.rbd-mirror.tc-" + uuid.NewString()
	keyring, err := m.pair.config.Destination.Ceph(ctx, "auth", "get-or-create", clientName,
		"mon", "profile rbd-mirror", "osd", "profile rbd")
	if err != nil {
		return nil, fmt.Errorf("create RBD mirror daemon credentials: %w", err)
	}
	sourceFacts, err := ceph.FactsOf(m.pair.config.Source)
	if err != nil {
		return nil, err
	}
	daemonOpts := append([]testcontainers.ContainerCustomizer{
		m.pair.config.Destination.WithClient(), servicehook.Replication(m.pair.config.Destination, m.pair.config.Source, true),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader: bytes.NewReader(keyring), ContainerFilePath: "/etc/ceph/rbd-mirror.keyring", FileMode: 0o600,
		}),
	}, daemonStart(m.pair.config.Timing, clientName)...)
	if !sourceFacts.UsesHostNetwork {
		daemonOpts = append(daemonOpts, network.WithNetworkName(nil, sourceFacts.NetworkName))
	}
	ctr, err := m.roster.launch(ctx, daemonOpts, opts)
	var daemon *Daemon
	if ctr != nil {
		daemon = &Daemon{Container: ctr, DaemonName: name, ClientName: clientName, owner: m, receiverHandle: ctr, receiverContainerID: ctr.GetContainerID(), receiverClientName: clientName, receiverDaemonName: name, receiverStartupConfirmed: err == nil}
		m.owned.AddOwned(daemon, m.pair.config.Destination, ctr)
		if m.roster.add(daemon) {
			m.Container = daemon
		}
	}
	if err != nil {
		var started testcontainers.Container
		if ctr != nil {
			started = ctr
		}
		return daemon, servicehook.StartupContext(ctx, "rbd-mirror."+name, started, fmt.Errorf("run destination RBD mirror daemon: %w", err))
	}
	if err := m.pair.config.Timing.verify(ctx, ctr, name); err != nil {
		if daemon != nil {
			daemon.receiverStartupConfirmed = false
		}
		return daemon, fmt.Errorf("verify RBD mirror timing: %w", err)
	}
	return daemon, nil
}

// adminSocket is the admin socket of a receiver process in its container.
const adminSocket = "/tmp/rbd-mirror.asok"

// daemonStart sets the command, the environment and the readiness wait of a
// receiver process.
func daemonStart(timing TimingProfile, clientName string) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("rbd-mirror"),
		testcontainers.WithCmd(timing.command("-f", "--name", clientName, "--keyring", "/etc/ceph/rbd-mirror.keyring",
			"--admin-socket", adminSocket, "--log-to-stderr=true", "--log-to-file=false")...),
		testcontainers.WithEnv(daemonEnv),
		clusterutil.WaitReady(time.Minute, wait.ForExec([]string{"test", "-S", adminSocket})),
	}
}

// sorted returns the members ordered by daemon name.
func (r *rbdDaemonRoster) sorted() []*Daemon {
	daemons := slices.Clone(r.daemons)
	slices.SortFunc(daemons, func(a, b *Daemon) int { return strings.Compare(a.DaemonName, b.DaemonName) })
	return daemons
}

// named reports whether a member already uses name.
func (r *rbdDaemonRoster) named(name string) bool {
	return slices.ContainsFunc(r.daemons, func(d *Daemon) bool { return d.DaemonName == name })
}

// has reports whether d is a member, by identity.
func (r *rbdDaemonRoster) has(d *Daemon) bool { return slices.Contains(r.daemons, d) }

// launch starts a daemon container from the shared image with the
// fixture-wide customizers after base and before this daemon's own opts.
func (r *rbdDaemonRoster) launch(ctx context.Context, base, opts []testcontainers.ContainerCustomizer) (*testcontainers.DockerContainer, error) {
	all := append(slices.Clone(base), r.opts...)
	return testcontainers.Run(ctx, r.image, append(all, opts...)...)
}

// add records d as a member and reports whether it is the initial daemon,
// the first one ever added.
func (r *rbdDaemonRoster) add(d *Daemon) bool {
	r.daemons = append(r.daemons, d)
	if r.initialName != "" {
		return false
	}
	r.initialName = d.DaemonName
	return true
}

// remove drops member d and reports whether it was the initial daemon.
func (r *rbdDaemonRoster) remove(d *Daemon) bool {
	r.daemons = slices.DeleteFunc(r.daemons, func(m *Daemon) bool { return m == d })
	return d.DaemonName == r.initialName
}

// Remove terminates this daemon and removes it from its fixture's membership.
// Removing the last process deliberately pauses replication while retaining
// peer and image state; AddDaemon can resume it. Failed cleanup retains
// membership for a retry. The embedded initial-daemon handle is cleared when
// the initial daemon is removed.
//
//purpose:condition,lifetime
func (d *Daemon) Remove(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if d == nil || d.owner == nil {
		return unownedDaemon()
	}
	m := d.owner
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return err
	}
	defer m.mu.Unlock()
	if m.closed {
		return servicehook.Invalid(errors.New("RBD mirror fixture is terminated"))
	}
	if !m.roster.has(d) {
		return servicehook.Invalid(fmt.Errorf("RBD mirror daemon %q is not owned by this fixture", d.DaemonName))
	}
	if err := d.Terminate(ctx, opts...); err != nil {
		return fmt.Errorf("remove RBD mirror daemon %s: %w", d.DaemonName, err)
	}
	if m.roster.remove(d) {
		m.Container = nil
	}
	return nil
}

// validateRBDMirrorDaemonName is the daemon name rule of AddDaemon: 1 to 63
// ASCII letters, digits, underscores or hyphens, not starting with a hyphen.
func validateRBDMirrorDaemonName(name string) error {
	if !naming.ValidMirrorDaemonName(name, naming.RBDMirrorDaemons) {
		return servicehook.Invalid(errors.New("RBD mirror daemon name must contain 1 to 63 ASCII letters, digits, underscores or hyphens, without a leading hyphen"))
	}
	return nil
}

// Rebootstrap creates or refreshes this link's destination receiving peer using
// the existing setup clients. It does exactly what RebootstrapPeer does, whose
// documentation holds the full contract, but does not return the confirmed
// peer UUID.
//
// Deprecated: As of v1.3.0, use RebootstrapPeer.
//
//purpose:condition
func (m *Container) Rebootstrap(ctx context.Context) error { return m.rebootstrap(ctx, nil) }

// RebootstrapPeer creates or refreshes this link's destination receiving peer
// using the existing setup clients and returns its confirmed UUID. It is
// useful after an explicit peer removal, and fills credentials and upgrades a
// matching tx-only peer to rx-tx when creating a reverse link. Native
// bootstrap import refreshes its monitor/key attributes but does not populate
// an existing peer's client name or receiving direction. The caller owns the
// policy for quiescing writes and resynchronizing images.
//
// After an explicit peer removal it creates a new peer with a new UUID;
// request rbd mirror image resync on the destination for images that must
// catch up. Changing remote monitor addresses invalidates the session
// evidence pinned by watches and namespace views, even if the UUID survives.
// The previous receiver-observation generation ends as soon as
// RebootstrapPeer reaches its first native change, including on later
// failure; a call refused earlier (busy fixture, cancelled context, failed
// preflight) keeps it. Only a fully confirmed call installs the new peer
// generation, and waits already running never adopt it. Bind Namespace views
// again and check ReceiverStatus before relying on replay.
//
//purpose:condition
func (m *Container) RebootstrapPeer(ctx context.Context) (string, error) {
	var id string
	if err := m.rebootstrap(ctx, &id); err != nil {
		return "", err
	}
	return id, nil
}

func (m *Container) rebootstrap(ctx context.Context, id *string) (returnErr error) {
	if m == nil {
		return unavailableFixture()
	}
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return err
	}
	defer m.mu.Unlock()
	if m.closed || m.pair.sourceClient == nil || m.pair.destinationClient == nil {
		return unavailableFixture()
	}
	if err := m.pair.checkPolicyIdentities(ctx); err != nil {
		return err
	}
	var receiverCandidate *rbdReceiverPeerIdentity
	if m.receiver.clusters != nil {
		if err := m.receiver.checkClusterFSIDs(ctx, &m.pair); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Invalidate only after owner/preflight/context admission, immediately
		// before the first owned native bootstrap mutation attempt. A reply lost
		// later must not leave a previous readiness capability usable.
		m.receiver.peer = nil
		m.receiver.generation++
		defer func() {
			// Registered before token cleanup: LIFO cleanup completes first.
			ctxErr := ctx.Err()
			if returnErr == nil && ctxErr != nil {
				returnErr = rbdReceiverQuery(ctx, "confirm RBD receiving bootstrap", ctxErr)
			}
			if returnErr == nil && receiverCandidate != nil && ctxErr == nil {
				receiverCandidate.generation = m.receiver.generation
				m.receiver.peer = receiverCandidate
				if id != nil {
					*id = receiverCandidate.uuid
				}
			}
		}()
	}
	token, bootstrap, err := m.pair.createBootstrapToken(ctx)
	if err != nil {
		return err
	}
	tokenPath := "/tmp/rbd-mirror-peer-token-" + uuid.NewString()
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := multicluster.Exec(cleanupCtx, m.pair.destinationClient, "rm", "-f", tokenPath); err != nil {
			returnErr = errors.Join(returnErr, fmt.Errorf("remove RBD mirror peer token file: %w", err))
		}
	}()
	if err := m.pair.importBootstrapToken(ctx, token, tokenPath); err != nil {
		return err
	}
	fsid, sourceMirrorUUID, err := m.pair.sourceIdentity(ctx, bootstrap)
	if err != nil {
		return err
	}
	if err := m.pair.reconcileImportedPeer(ctx, bootstrap, fsid, sourceMirrorUUID); err != nil {
		return err
	}
	if m.receiver.clusters != nil {
		receiverCandidate, err = m.receiver.capturePeer(ctx, &m.pair, bootstrap)
		if err != nil {
			return err
		}
	}
	return nil
}

type rbdMirrorPeer struct {
	UUID       string `json:"uuid"`
	Direction  string `json:"direction"`
	SiteName   string `json:"site_name"`
	MirrorUUID string `json:"mirror_uuid"`
	ClientName string `json:"client_name"`
}

type rbdBootstrapIdentity struct {
	FSID       string
	ClientName string
}

// Decode only identity fields. Neither errors nor callers need the CephX key.
func decodeRBDBootstrapIdentity(token []byte) (rbdBootstrapIdentity, error) {
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(token)))
	if err != nil {
		return rbdBootstrapIdentity{}, errors.New("invalid bootstrap token encoding")
	}
	var identity struct {
		FSID     string `json:"fsid"`
		ClientID string `json:"client_id"`
	}
	if err := json.Unmarshal(decoded, &identity); err != nil {
		return rbdBootstrapIdentity{}, errors.New("invalid bootstrap token identity JSON")
	}
	if _, err := uuid.Parse(identity.FSID); err != nil {
		return rbdBootstrapIdentity{}, errors.New("invalid bootstrap token cluster FSID")
	}
	if identity.ClientID == "" || strings.HasPrefix(identity.ClientID, "-") || strings.ContainsAny(identity.ClientID, "/ \t\r\n") {
		return rbdBootstrapIdentity{}, errors.New("invalid bootstrap token client identity")
	}
	return rbdBootstrapIdentity{FSID: identity.FSID, ClientName: "client." + identity.ClientID}, nil
}

// matchingRBDMirrorPeer finds the one peer of the source identity among the
// peers that rbdNativeRead.policy returned from a strict pool info read.
func matchingRBDMirrorPeer(peers json.RawMessage, site, fsid, mirrorUUID string) (rbdMirrorPeer, error) {
	if site == "" || fsid == "" || mirrorUUID == "" {
		return rbdMirrorPeer{}, errors.New("source site, FSID and mirror UUID are required")
	}
	var decoded []rbdMirrorPeer
	if len(peers) != 0 {
		if err := json.Unmarshal(peers, &decoded); err != nil {
			return rbdMirrorPeer{}, fmt.Errorf("decode RBD pool info peers: %w", err)
		}
	}
	var match rbdMirrorPeer
	for _, peer := range decoded {
		if peer.SiteName != site && peer.SiteName != fsid {
			continue
		}
		if peer.UUID == "" || (peer.MirrorUUID != "" && peer.MirrorUUID != mirrorUUID) {
			return rbdMirrorPeer{}, errors.New("peer site matches but its mirror identity is missing or conflicts")
		}
		if match.UUID != "" {
			return rbdMirrorPeer{}, errors.New("multiple RBD mirror peers match the source identity")
		}
		switch peer.Direction {
		case "rx-only", "rx-tx", "tx-only":
		default:
			return rbdMirrorPeer{}, fmt.Errorf("unsupported RBD peer direction %q", peer.Direction)
		}
		match = peer
	}
	if match.UUID == "" {
		return rbdMirrorPeer{}, errors.New("imported RBD mirror peer is missing")
	}
	return match, nil
}

// SourceRBD executes the RBD CLI in this link's source setup client. Arguments
// are passed without shell interpolation; use --format json for state queries.
//
// The command runs under the process supervisor that RunNativeCommand uses.
// The supervisor stops it shortly before ctx's deadline, and keeps at most
// 16 MiB of its standard output; a command that it stopped or that wrote more
// returns an error that wraps ceph.ErrNativeCommandIncomplete. A nonzero exit
// is a *ceph.NativeFailure. A call whose ctx ends stops the command before it
// returns, and a stop that cannot be confirmed returns a
// *ceph.NativeCommandUnstoppedError, whose Stop retries it, as does Terminate
// of the source cluster.
//
//purpose:native
func (m *Container) SourceRBD(ctx context.Context, args ...string) ([]byte, error) {
	if m == nil {
		return nil, servicehook.Invalid(errors.New("RBD mirror source setup client is unavailable"))
	}
	return m.pair.sourceRBD(ctx, args...)
}

// DestinationRBD executes the RBD CLI in the destination setup client. It can
// promote/demote images, request resync, and inspect or remove explicit peers.
// It has the stop and limit contract of SourceRBD; Terminate of the
// destination cluster retries an unconfirmed stop.
//
//purpose:native
func (m *Container) DestinationRBD(ctx context.Context, args ...string) ([]byte, error) {
	if m == nil {
		return nil, servicehook.Invalid(errors.New("RBD mirror destination setup client is unavailable"))
	}
	return m.pair.destinationRBD(ctx, args...)
}

func (p *rbdMirrorPair) sourceRBD(ctx context.Context, args ...string) ([]byte, error) {
	if p.sourceClient == nil {
		return nil, servicehook.Invalid(errors.New("RBD mirror source setup client is unavailable"))
	}
	return multicluster.Exec(ctx, p.sourceClient, append([]string{"rbd"}, args...)...)
}

func (p *rbdMirrorPair) destinationRBD(ctx context.Context, args ...string) ([]byte, error) {
	if p.destinationClient == nil {
		return nil, servicehook.Invalid(errors.New("RBD mirror destination setup client is unavailable"))
	}
	return multicluster.Exec(ctx, p.destinationClient, append([]string{"rbd"}, args...)...)
}

// createBootstrapToken creates a source peer bootstrap token and reads the
// identity it carries.
func (p *rbdMirrorPair) createBootstrapToken(ctx context.Context) ([]byte, rbdBootstrapIdentity, error) {
	token, err := p.sourceRBD(ctx, "mirror", "pool", "peer", "bootstrap", "create", "--site-name", p.config.SourceSite, p.config.Pool)
	if err != nil {
		return nil, rbdBootstrapIdentity{}, fmt.Errorf("create RBD mirror peer token: %w", err)
	}
	if len(bytes.TrimSpace(token)) == 0 {
		return nil, rbdBootstrapIdentity{}, errors.New("source returned an empty RBD mirror peer token")
	}
	bootstrap, err := decodeRBDBootstrapIdentity(token)
	if err != nil {
		return nil, rbdBootstrapIdentity{}, fmt.Errorf("read source RBD mirror bootstrap identity: %w", err)
	}
	return token, bootstrap, nil
}

// importBootstrapToken copies the token to tokenPath on the destination and
// imports it as an rx-only peer. The caller removes the file.
func (p *rbdMirrorPair) importBootstrapToken(ctx context.Context, token []byte, tokenPath string) error {
	if err := p.destinationClient.CopyToContainer(ctx, token, tokenPath, 0o600); err != nil {
		return fmt.Errorf("copy RBD mirror peer token: %w", servicehook.ClassifyExec(ctx, err))
	}
	if err := p.checkPolicyIdentities(ctx); err != nil {
		return err
	}
	if _, err := p.destinationRBD(ctx, "mirror", "pool", "peer", "bootstrap", "import",
		"--site-name", p.config.DestinationSite, "--direction", "rx-only", p.config.Pool, tokenPath); err != nil {
		return fmt.Errorf("import rx-only RBD mirror peer: %w", err)
	}
	return nil
}

// sourceIdentity reads the source cluster FSID, which must be the token's, and
// the source pool's mirror UUID.
func (p *rbdMirrorPair) sourceIdentity(ctx context.Context, bootstrap rbdBootstrapIdentity) (fsid, mirrorUUID string, err error) {
	raw, err := multicluster.Exec(ctx, p.sourceClient, "ceph", "fsid")
	if err != nil {
		return "", "", fmt.Errorf("read source cluster identity: %w", err)
	}
	fsid = strings.TrimSpace(string(raw))
	if bootstrap.FSID != fsid {
		return "", "", errors.New("source RBD bootstrap token has a conflicting cluster identity")
	}
	// The policy reader refuses a malformed or duplicate-key document and a
	// non-canonical mirror UUID, and reads the UUID that an rbd without
	// remote namespaces, as in Ceph 19, does not print.
	policy, _, err := rbdSetupRead.policy(ctx, p.sourceClient, p.config.Pool, "", p.legacyClient(p.sourceClient))
	if err != nil {
		return "", "", fmt.Errorf("read source RBD mirror identity: %w", err)
	}
	if policy.MirrorUUID == "" {
		return "", "", errors.New("read source RBD mirror identity: the source pool has no mirror UUID")
	}
	return fsid, policy.MirrorUUID, nil
}

// reconcileImportedPeer completes the imported peer. Bootstrap import reuses
// an existing peer without updating its client or direction; it does refresh
// the monitor/key attributes from the token. The remote daemon can already
// have registered this site as tx-only, so the peer is matched by both its
// site identity and the source mirror UUID and only this link is updated.
func (p *rbdMirrorPair) reconcileImportedPeer(ctx context.Context, bootstrap rbdBootstrapIdentity, fsid, sourceMirrorUUID string) error {
	_, peers, err := rbdSetupRead.policy(ctx, p.destinationClient, p.config.Pool, "", p.legacyClient(p.destinationClient))
	if err != nil {
		return fmt.Errorf("read destination RBD mirror peer: %w", err)
	}
	peer, err := matchingRBDMirrorPeer(peers, p.config.SourceSite, fsid, sourceMirrorUUID)
	if err != nil {
		return fmt.Errorf("identify imported RBD mirror peer: %w", err)
	}
	if peer.ClientName != bootstrap.ClientName {
		if err := p.checkPolicyIdentities(ctx); err != nil {
			return err
		}
		if _, err := p.destinationRBD(ctx, "mirror", "pool", "peer", "set", p.config.Pool, peer.UUID, "client", bootstrap.ClientName); err != nil {
			return fmt.Errorf("configure imported RBD mirror peer client: %w", err)
		}
	}
	if peer.Direction == "tx-only" {
		if err := p.checkPolicyIdentities(ctx); err != nil {
			return err
		}
		if _, err := p.destinationRBD(ctx, "mirror", "pool", "peer", "set", p.config.Pool, peer.UUID, "direction", "rx-tx"); err != nil {
			return fmt.Errorf("enable receiving on imported RBD mirror peer: %w", err)
		}
	}
	return p.checkPolicyIdentities(ctx)
}

// EnableImage enables the configured snapshot or journal mode on an existing
// source image in this link's Pool and SourceNamespace. imageName is a name, without pool, namespace
// or snapshot syntax, under the rule of ImageStatus. A matching enabled image is left unchanged; a different
// enabled mode is rejected before any mutation. A successful enable is
// confirmed on the same native image ID in the configured mode.
//
// Journal mode requires the exclusive-lock image feature. The native enable
// command adds journaling when necessary; this method does not change the
// image's other features or broaden the pool's mirroring scope. Callers must
// quiesce their application before changing an existing image's mirroring.
//
//purpose:construction
func (m *Container) EnableImage(ctx context.Context, imageName string) error {
	if m == nil {
		return servicehook.Invalid(errors.New("RBD mirror source setup client is unavailable"))
	}
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return err
	}
	defer m.mu.Unlock()
	if m.closed || m.pair.sourceClient == nil {
		return servicehook.Invalid(errors.New("RBD mirror source setup client is unavailable or terminated"))
	}
	if !resourcename.Valid(imageName, resourcename.Name) {
		return servicehook.Invalid(errors.New("RBD image must be a name without pool, namespace, snapshot or option syntax"))
	}
	if m.pair.config.Scope == ScopePool {
		return servicehook.Invalid(errors.New("pool-scope mirroring enrolls journal-enabled images automatically; EnableImage is only for image scope"))
	}
	if err := m.pair.checkPolicyIdentities(ctx); err != nil {
		return err
	}
	mode := m.pair.config.Mode
	image := rbdMirrorImageSpec(m.pair.config.Pool, m.pair.config.SourceNamespace, imageName)
	data, err := rbdSetupRead.imageInfoReply(ctx, m.pair.sourceClient, "read source RBD image", image)
	if err != nil {
		return err
	}
	before, err := rbdObservedRead.decodeImageInfo(data, imageName, "")
	if err != nil && !errors.Is(err, errRBDImageMirroringDisabled) {
		return fmt.Errorf("verify source RBD image: %w", err)
	}
	if err == nil {
		if before.State != "enabled" {
			return servicehook.Invalid(fmt.Errorf("source image mirroring is %q, expected a stable enabled or disabled state", before.State))
		}
		if before.Mode != mode {
			return servicehook.Invalid(fmt.Errorf("source image already uses %s mirroring; changing to %s requires explicit disable/reconfiguration", before.Mode, mode))
		}
		return m.pair.checkPolicyIdentities(ctx)
	}
	if mode == ModeJournal {
		var info struct {
			Features []string `json:"features"`
		}
		if err := json.Unmarshal(data, &info); err != nil {
			return rbdImageGuardError("decode source RBD image features")
		}
		if !slices.Contains(info.Features, "exclusive-lock") {
			return servicehook.Invalid(errors.New("journal mirroring requires the source image's exclusive-lock feature; enable it explicitly before mirroring"))
		}
	}
	if err := m.pair.checkPolicyIdentities(ctx); err != nil {
		return err
	}
	if _, err := m.SourceRBD(ctx, "mirror", "image", "enable", image, string(mode)); err != nil {
		return fmt.Errorf("enable source %s RBD mirroring: %w", mode, err)
	}
	after, err := rbdObservedRead.imageInfo(ctx, m.pair.sourceClient, image, imageName, mode)
	if err != nil {
		return fmt.Errorf("confirm source RBD image mirroring: %w", err)
	}
	if after.ID != before.ID || after.State != "enabled" {
		return rbdImageGuardError("source RBD image identity or enabled mirroring state was not confirmed")
	}
	return m.pair.checkPolicyIdentities(ctx)
}

// Terminate removes the daemon and setup clients while preserving both clusters,
// their image data, and the mirroring/auth configuration written during setup.
//
//purpose:lifetime
func (m *Container) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if m == nil {
		return nil
	}
	return multicluster.TerminateFixture(ctx, &m.mu, &m.closed, &m.owned, func() {
		m.roster.daemons = nil
		m.Container = nil
	}, opts...)
}

func normalizeRBDMirrorConfig(config Config) (Config, error) {
	count, err := multicluster.NormalizeInitialMirrorDaemonCount(config.DaemonCount, config.NoInitialDaemons)
	if err != nil {
		return config, fmt.Errorf("RBD %w", err)
	}
	config.DaemonCount = count
	config.Pool = strings.TrimSpace(config.Pool)
	config.SourceSite = strings.TrimSpace(config.SourceSite)
	config.DestinationSite = strings.TrimSpace(config.DestinationSite)
	config, err = normalizeRBDMirrorScopeAndNamespaces(config)
	if err != nil {
		return config, err
	}
	mode, err := normalizeRBDMirrorMode(config.Mode)
	if err != nil {
		return config, err
	}
	config.Mode = mode
	if err := config.Timing.validate(mode); err != nil {
		return config, err
	}
	if config.SourceSite == "" {
		config.SourceSite = "source"
	}
	if config.DestinationSite == "" {
		config.DestinationSite = "destination"
	}
	if config.Pool == "" {
		return config, errors.New("RBD pool is required")
	}
	if !naming.ValidPoolReference(config.Pool, rbdMirrorPoolRule) {
		return config, errors.New("RBD pool must be a pool name without namespace or option syntax")
	}
	if strings.HasPrefix(config.SourceSite, "-") || strings.HasPrefix(config.DestinationSite, "-") {
		return config, errors.New("RBD site names must not begin with '-'")
	}
	if config.SourceSite == config.DestinationSite {
		return config, errors.New("source and destination RBD site names must differ")
	}
	return config, nil
}

// rbdMirrorPoolRule is the pool name rule of Config.Pool: a name that the
// rbd CLI takes as one pool argument.
var rbdMirrorPoolRule = naming.PoolReferenceRule{CLIArgument: true}

func normalizeRBDMirrorMode(mode Mode) (Mode, error) {
	if mode == "" {
		return ModeSnapshot, nil
	}
	switch mode {
	case ModeSnapshot, ModeJournal:
		return mode, nil
	default:
		return "", servicehook.Invalid(fmt.Errorf("unsupported RBD mirror mode %q; use snapshot or journal", mode))
	}
}

func unownedDaemon() error {
	return servicehook.Invalid(errors.New("RBD mirror daemon is not owned by a fixture"))
}

func unavailableFixture() error {
	return servicehook.Invalid(errors.New("RBD mirror fixture is unavailable or terminated"))
}
