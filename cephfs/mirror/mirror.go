package mirror

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/google/uuid"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Option carries the Config of a mirror to Run. It is not a container
// customization: its Customize does nothing, so it never reaches a daemon.
type Option struct{ config Config }

// Customize implements testcontainers.ContainerCustomizer.
func (Option) Customize(*testcontainers.GenericContainerRequest) error { return nil }

// WithConfig is the grouped option function that carries config to Run. Run
// takes exactly one. Directories is copied.
//
//purpose:construction
func WithConfig(config Config) Option {
	config.Directories = slices.Clone(config.Directories)
	return Option{config: config}
}

// Config connects existing CephFS filesystems. The caller creates
// both clusters and their MDS/filesystems before starting snapshot mirroring.
//
// DestinationSite is the site name recorded in the peer: default destination,
// without @, / or whitespace. A negative DaemonCount is refused. With
// NoInitialDaemons no mirror container is created, the embedded container is
// nil and Daemons is empty; directory policies can still be registered, but
// readiness and snapshot waits stay unready until a daemon is added, and the
// first daemon added becomes the embedded container.
type Config struct {
	Source, Destination                     *ceph.Container
	SourceFilesystem, DestinationFilesystem string
	DestinationSite                         string
	// Directories requires at least one directory even with NoInitialDaemons.
	Directories []string
	// DaemonCount defaults to one. Multiple daemons let the native MGR module
	// distribute directories and reassign them after an instance disappears.
	DaemonCount int
	// NoInitialDaemons configures peer and initial directory policies without
	// starting a mirror daemon. DaemonCount must be zero. AddDaemon starts
	// processes explicitly later; DaemonCount=0 otherwise still defaults to one.
	NoInitialDaemons bool
	// OriginalProcessClientFactory enables a process observer for each
	// daemon, which an interrupted peer or directory removal needs to prove
	// that the original daemon process stopped. It returns a new raw Docker
	// client from github.com/moby/moby/client for the engine that runs the
	// daemons, such as the Client field of testcontainers.NewDockerClientWithOpts;
	// the fixture owns and closes it. The factory must honor ctx; a non-nil
	// client returned with an error is closed. A failed binding does not fail
	// Run; Daemon.ProcessObserverBindingStatus reports it. Nil disables
	// the observer, and an interrupted removal then stays blocked until the
	// fixture is terminated.
	OriginalProcessClientFactory func(context.Context) (*mobycl.Client, error)
}

// Daemon is one owned mirror process. DaemonName is a stable fixture
// identity; the native instance identity is its authenticated client GID.
// All daemons in a fixture share SourceClientEntity and the same peer policy.
type Daemon struct {
	testcontainers.Container
	DaemonName          string
	owner               *Container
	registeredID        string
	registeredName      string
	mu                  sync.Mutex
	removed             bool
	originalProcess     *cephFSBoundOriginalProcess
	processBindingState string
}

// Terminate removes this process without modifying cluster policy. Successful
// cleanup is remembered so fixture cleanup does not run container hooks twice;
// a failed removal remains retryable. Remove also removes its membership.
//
//purpose:condition,lifetime
func (daemon *Daemon) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if daemon == nil {
		return nil
	}
	return multicluster.TerminateOnce(ctx, &daemon.mu, &daemon.removed, daemon.Container, opts...)
}

// Container is the fixture that Run returns. It owns a cohort of mirror
// daemons, which may be empty, and the network attachments it adds to source
// MGR candidates, and it coordinates the peer and directory operations on the
// two filesystems. It does not own either Ceph cluster or the filesystems'
// data. The embedded testcontainers.Container is the initial daemon only: it
// is nil with Config.NoInitialDaemons until the first AddDaemon and becomes
// nil after that daemon is removed; a later daemon never takes its place. Use
// Daemons for the current topology, and Terminate for the whole fixture.
type Container struct {
	testcontainers.Container
	// SourceFilesystem and DestinationFilesystem name the mirrored
	// filesystems on the source and destination clusters. Edits to these copies
	// do not change or disable the link.
	SourceFilesystem, DestinationFilesystem string
	// SourceClientEntity and DestinationClientEntity are the Cephx entities
	// that the fixture created on each side for the daemons and the peer.
	// Edits to these copies do not affect operations.
	SourceClientEntity, DestinationClientEntity string
	// Directories is a copy of what RegisteredDirectories returns, which
	// the directory methods replace after each change.
	//
	// Deprecated: As of v1.1.0, use RegisteredDirectories, which takes a copy
	// under the fixture's lock while the directory methods may run.
	Directories []string

	owned multicluster.Resources
	mu    sync.Mutex
	// registered is the list RegisteredDirectories returns.
	registered []string
	// pair is the source/destination identity that Run records; the
	// exported descriptors above are copies a caller may edit, never a
	// native selector.
	pair cephFSMirrorPair
	// peer is the owned peer and the import in flight.
	peer cephFSMirrorPeer
	// ops is the explicit peer and directory operations in flight. It
	// decides which of them, and which daemon and directory changes, may
	// overlap.
	ops               mirrorOperations
	managerNetworking *cephFSManagerNetworking
	closed            bool
	// roster is the daemon membership and how a new daemon is launched.
	roster cephFSDaemonRoster
	// directories is the owned directory registrations, their pending
	// releases and generations.
	directories cephFSDirectoryOwnership
}

// TODO(v2): Make the one-second scan interval opt-in. Existing Run calls would still compile but could take longer to discover directories.

// Run configures one-way directory snapshot mirroring between two
// existing filesystems and starts each initial cephfs-mirror in a separate
// container. NoInitialDaemons retains setup without launching a daemon. img is
// the mirror daemon image and is required: it must meet the cephfs (or all)
// role requirements, including cephfs-mirror and the ceph CLI used to query its
// local admin socket, and is refused when it is selected for another role and
// neither cluster selects it for CephFS. The source cluster's CephFS image is the usual choice: it is the
// Images.CephFS field of the ClusterFacts that ceph.FactsOf returns for the
// source's *ceph.Container, once its error is checked. The Config comes
// from exactly one WithConfig among opts; the other customizers apply to the
// daemons. The setup commands run with the Ceph CLI in each cluster's control
// container, not in this image. MGRs must supply mirroring.
// A non-nil result returned with an error must be terminated for partial cleanup.
// Terminate leaves Ceph auth, peer and directory policies in the caller-owned
// disposable clusters; it does not undo configuration or delete mirrored data.
// Both clusters must use the same network mode. Host mode requires no extra
// daemon or manager attachment; bridge mode joins the peer cluster network.
// Initial daemon names are a through z, then node-27 and onward.
//
// Run checks both filesystems before changing either cluster. It enables
// the MGR mirroring module on both clusters, in bridge mode
// connects every source MGR candidate to the destination network (the source
// MGR checks the destination filesystem when the peer is imported), creates
// the source principal client.tc-cephfs-mirror-<suffix> and
// authorizes client.tc-cephfs-peer-<suffix> with rwps on / of the destination
// filesystem. Pass the embedded *ceph.Container of a *cephfs.Container, such as
// cluster.Container.
//
//purpose:construction
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Container, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("configure CephFS mirror: %w", err)
	}
	carrier, opts, err := multicluster.SplitConfig[Option]("CephFS mirror", "WithConfig", opts)
	if err != nil {
		return nil, err
	}
	image := img
	config, err := normalizeCephFSMirrorConfig(carrier.config)
	if err != nil {
		return nil, err
	}
	if err := multicluster.ValidatePair(ctx, image, config.Source, config.Destination); err != nil {
		return nil, err
	}
	if err := multicluster.RequireRoleImage(image, multicluster.RoleCephFS, config.Source, config.Destination); err != nil {
		return nil, fmt.Errorf("configure CephFS mirror daemon image: %w", err)
	}
	if _, err := cephFSManagerCandidates(ctx, config.Source); err != nil {
		return nil, err
	}
	// Refuse missing filesystems before enabling modules or creating credentials.
	if _, err := readFilesystemIdentity(ctx, config.Source, config.SourceFilesystem, "check source filesystem"); err != nil {
		return nil, fmt.Errorf("check SourceFilesystem: %w", err)
	}
	if _, err := readFilesystemIdentity(ctx, config.Destination, config.DestinationFilesystem, "check destination filesystem"); err != nil {
		return nil, fmt.Errorf("check DestinationFilesystem: %w", err)
	}
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	sourceID, destinationID := "tc-cephfs-mirror-"+suffix, "tc-cephfs-peer-"+suffix
	mirror := &Container{
		SourceFilesystem: config.SourceFilesystem, DestinationFilesystem: config.DestinationFilesystem,
		SourceClientEntity: "client." + sourceID, DestinationClientEntity: "client." + destinationID,
		Directories: slices.Clone(config.Directories), registered: slices.Clone(config.Directories),
		pair: cephFSMirrorPair{
			source: config.Source, destination: config.Destination,
			sourceFilesystem: config.SourceFilesystem, destinationFilesystem: config.DestinationFilesystem,
			sourceClient: "client." + sourceID, destinationClient: "client." + destinationID,
			destinationSite: config.DestinationSite,
		},
		roster: cephFSDaemonRoster{image: image, sourceID: sourceID, opts: slices.Clone(opts), processClientFactory: config.OriginalProcessClientFactory},
	}
	if err := mirror.enableMirroring(ctx, config); err != nil {
		return mirror, err
	}
	if err := mirror.loadFilesystemIdentity(ctx); err != nil {
		return mirror, err
	}
	if _, err := mirror.RebootstrapPeer(ctx); err != nil {
		return mirror, err
	}
	for i := 0; i < config.DaemonCount; i++ {
		if _, err := mirror.AddDaemon(ctx, multicluster.InitialMirrorDaemonName(i)); err != nil {
			return mirror, err
		}
	}
	// Register the complete initial set before assigning directories. Tentacle's
	// native add-instance policy has a throttled shuffle path; starting processes
	// one by one with already-assigned directories needlessly enters that path.
	if config.DaemonCount > 0 {
		if err := mirror.waitForDaemonRegistrations(ctx, config.DaemonCount); err != nil {
			return mirror, err
		}
	}
	for _, directory := range config.Directories {
		if _, err := config.Source.Ceph(ctx, "fs", "snapshot", "mirror", "add", config.SourceFilesystem, directory); err != nil {
			return mirror, fmt.Errorf("configure CephFS mirror directory %q: %w", directory, err)
		}
		mirror.registerDirectory(directory, false)
	}
	if err := ctx.Err(); err != nil {
		return mirror, fmt.Errorf("confirm CephFS mirror construction: %w", err)
	}
	return mirror, nil
}

// enableMirroring enables the mirroring manager module on both clusters,
// attaches the managers, creates the daemons' source credentials and the
// destination peer authorization and enables snapshot mirroring of the source
// filesystem. Run calls it before the mirror is shared.
func (mirror *Container) enableMirroring(ctx context.Context, config Config) error {
	for _, cluster := range []*ceph.Container{config.Source, config.Destination} {
		if _, err := cluster.Ceph(ctx, "mgr", "module", "enable", "mirroring"); err != nil {
			return fmt.Errorf("enable CephFS mirroring manager module: %w", err)
		}
	}
	if err := mirror.AttachManagers(ctx); err != nil {
		return err
	}
	keyring, err := config.Source.Ceph(ctx, "auth", "get-or-create", mirror.pair.sourceClient,
		"mon", "profile cephfs-mirror", "mds", "allow r fsname="+config.SourceFilesystem,
		"osd", "allow rw tag cephfs metadata="+config.SourceFilesystem+", allow r tag cephfs data="+config.SourceFilesystem, "mgr", "allow r")
	if err != nil {
		return fmt.Errorf("create source CephFS mirror credentials: %w", err)
	}
	mirror.roster.keyring = slices.Clone(keyring)
	if _, err := config.Destination.Ceph(ctx, "fs", "authorize", config.DestinationFilesystem, mirror.pair.destinationClient, "/", "rwps"); err != nil {
		return fmt.Errorf("authorize destination CephFS mirror peer: %w", err)
	}
	if _, err := config.Source.Ceph(ctx, "fs", "snapshot", "mirror", "enable", config.SourceFilesystem); err != nil {
		return fmt.Errorf("enable CephFS source snapshot mirroring: %w", err)
	}
	return nil
}

// RegisteredDirectories lists the paths registered through this fixture:
// Config.Directories, then later additions, without removed paths. Run lists
// Config.Directories before it registers them, so the Container that a failed
// Run returns may list paths Ceph never registered. Paths registered directly
// with the Ceph CLI are not included. The returned slice is a copy taken
// under the fixture's lock.
//
//purpose:observation
func (mirror *Container) RegisteredDirectories() []string {
	if mirror == nil {
		return nil
	}
	mirror.mu.Lock()
	defer mirror.mu.Unlock()
	return slices.Clone(mirror.registered)
}

// Daemons returns the owned daemon inventory sorted by DaemonName, including
// stopped and partially started processes. The returned slice is a copy.
// Native assignment convergence is asynchronous. This local snapshot waits
// for the fixture lock without a context, including during daemon startup.
// The slice-only result cannot report cancellation.
//
//purpose:observation
func (mirror *Container) Daemons() []*Daemon {
	if mirror == nil {
		return nil
	}
	mirror.mu.Lock()
	defer mirror.mu.Unlock()
	return mirror.roster.sorted()
}

// AddDaemon starts another process using this fixture's existing credentials,
// directories and peer. It does not bootstrap a second peer. Constructor
// customizers apply to every daemon, followed by the customizers supplied here.
// A non-nil partial result remains owned and may be removed or terminated.
// daemonName is 1 to 63 ASCII letters, digits, dots, underscores or hyphens,
// in any position, and unique within the fixture.
// Native peer discovery and assignment are asynchronous. Adding a daemon
// does not guarantee that the MGR will redistribute existing directories.
// Call RebalanceDirectories after AddDaemon to redistribute them.
// Ceph's Tentacle documentation describes native assignment and failover but
// also notes that deploying multiple CephFS mirror daemons is untested upstream.
//
//purpose:construction,condition
func (mirror *Container) AddDaemon(ctx context.Context, daemonName string, opts ...testcontainers.ContainerCustomizer) (*Daemon, error) {
	if err := mirror.lock(ctx); err != nil {
		return nil, err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return nil, err
	}
	if mirror.pair.source == nil || mirror.pair.destination == nil || !mirror.roster.configured() {
		return nil, servicehook.Invalid(errors.New("CephFS mirror is not initialized"))
	}
	if err := mirror.roster.admit(daemonName); err != nil {
		return nil, err
	}
	sourceFacts, err := ceph.FactsOf(mirror.pair.source)
	if err != nil {
		return nil, err
	}
	destinationFacts, err := ceph.FactsOf(mirror.pair.destination)
	if err != nil {
		return nil, err
	}
	peerNetwork := ""
	if !sourceFacts.UsesHostNetwork {
		peerNetwork = destinationFacts.NetworkName
	}
	container, err := testcontainers.Run(ctx, mirror.roster.image, append(mirror.roster.customizers(mirror.pair.source, peerNetwork, opts), servicehook.Replication(mirror.pair.source, mirror.pair.destination, true))...)
	var daemon *Daemon
	if container != nil {
		daemon = mirror.registerDaemonContainer(container, daemonName)
		if closeObserver := mirror.roster.bindProcessObserver(ctx, daemon, container, err); closeObserver != nil {
			mirror.owned.AddCleanup("close original CephFS process observer", closeObserver)
		}
	}
	if err != nil {
		var started testcontainers.Container
		if container != nil {
			started = container
		}
		return daemon, servicehook.StartupContext(ctx, "cephfs-mirror."+daemonName, started,
			fmt.Errorf("run CephFS snapshot mirror daemon %q: %w", daemonName, err))
	}
	return daemon, nil
}

// lock takes Container.mu for a public method. A nil and a terminated
// fixture are refused before anything else, as requests the fixture can
// never serve; after success the caller unlocks.
func (mirror *Container) lock(ctx context.Context) error {
	if mirror == nil {
		return cephFSRefusal("CephFS mirror fixture is unavailable")
	}
	if err := clusterutil.LockMutex(ctx, &mirror.mu); err != nil {
		return err
	}
	if mirror.closed {
		mirror.mu.Unlock()
		return errCephFSMirrorTerminated()
	}
	return nil
}

// Called under mirror.mu. Register partial startup results before propagating
// an error so either Daemon.Remove or Terminate can release them later.
func (mirror *Container) registerDaemonContainer(container testcontainers.Container, daemonName string) *Daemon {
	daemon := &Daemon{Container: container, DaemonName: daemonName, owner: mirror, registeredID: container.GetContainerID(), registeredName: daemonName}
	if mirror.roster.add(daemon) {
		mirror.Container = daemon
	}
	mirror.owned.AddOwned(daemon, mirror.pair.source, container)
	return daemon
}

// Remove terminates this owned process and removes it from its mirror's
// membership. Removing the last daemon is allowed for a complete replication
// outage; AddDaemon resumes using the same auth, peer and directory policy.
// Source and destination data are preserved. Native MGR registration and
// directory reassignment are asynchronous. A failed termination retains the
// membership so removal can be retried.
//
//purpose:condition,lifetime
func (daemon *Daemon) Remove(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if daemon == nil || daemon.owner == nil {
		return servicehook.Invalid(errors.New("CephFS mirror daemon is not owned by a mirror"))
	}
	mirror := daemon.owner
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if !mirror.roster.has(daemon) {
		return cephFSRefusal(fmt.Sprintf("CephFS mirror does not own daemon %q", daemon.DaemonName))
	}
	if err := daemon.Terminate(ctx, opts...); err != nil {
		return fmt.Errorf("remove CephFS mirror daemon %q: %w", daemon.DaemonName, err)
	}
	if mirror.roster.remove(daemon) {
		mirror.Container = nil
	}
	return nil
}

// Terminate removes owned containers and MGR network attachments. It leaves
// caller-owned clusters, auth entities, peer policies and snapshots intact.
// It may be retried after a cleanup error. Once cleanup starts, policy and
// daemon mutations are refused, even when cleanup needs a retry.
//
//purpose:lifetime
func (mirror *Container) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if mirror == nil {
		return nil
	}
	return multicluster.TerminateFixture(ctx, &mirror.mu, &mirror.closed, &mirror.owned, func() {
		mirror.roster.clear()
		mirror.Container = nil
	}, opts...)
}

func normalizeMirrorDirectory(directory string) (string, error) {
	if !path.IsAbs(directory) || strings.ContainsRune(directory, 0) {
		return "", servicehook.Invalid(fmt.Errorf("CephFS mirror directory %q must be an absolute path", directory))
	}
	return path.Clean(directory), nil
}

func normalizeCephFSMirrorConfig(config Config) (Config, error) {
	count, err := multicluster.NormalizeInitialMirrorDaemonCount(config.DaemonCount, config.NoInitialDaemons)
	if err != nil {
		return config, servicehook.Invalid(fmt.Errorf("CephFS %w", err))
	}
	config.DaemonCount = count
	for _, name := range []string{config.SourceFilesystem, config.DestinationFilesystem} {
		if !naming.PoolResource.MatchString(name) {
			return config, servicehook.Invalid(errors.New("source and destination CephFS names must use letters, digits, underscores, dots or hyphens, starting with a letter, digit or underscore"))
		}
	}
	if config.DestinationSite == "" {
		config.DestinationSite = "destination"
	}
	if strings.ContainsAny(config.DestinationSite, "@/\x00\r\n\t ") {
		return config, servicehook.Invalid(errors.New("CephFS destination site cannot contain separators or whitespace"))
	}
	if len(config.Directories) == 0 {
		return config, servicehook.Invalid(errors.New("at least one CephFS mirror directory is required"))
	}
	directories := make([]string, 0, len(config.Directories))
	for _, directory := range config.Directories {
		var err error
		directory, err = normalizeMirrorDirectory(directory)
		if err != nil {
			return config, err
		}
		for _, previous := range directories {
			if cephFSDirectoriesOverlap(directory, previous) {
				return config, servicehook.Invalid(fmt.Errorf("CephFS mirror directories %q and %q overlap", previous, directory))
			}
		}
		directories = append(directories, directory)
	}
	config.Directories = directories
	return config, nil
}

// cephFSDirectoriesOverlap reports two normalized paths that Ceph's
// directory policy cannot hold together: the same path, the root with any
// path, or one path inside the other.
func cephFSDirectoriesOverlap(a, b string) bool {
	return a == b || a == "/" || b == "/" || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}
