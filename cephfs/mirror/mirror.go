package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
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

// cephFSMirrorPair is the identity of a mirror's two filesystems that Run
// records: the clusters, the filesystem names and IDs, the source metadata
// pool and both metadata pool IDs, the client entities and the destination
// site. The IDs and pools are read from the clusters once, and
// identityConfirmed says they were. It is comparable, so a receipt keeps a
// copy and finds any later change with ==. Every native selector reads it,
// never the exported descriptors of Container.
type cephFSMirrorPair struct {
	source, destination                             *ceph.Container
	sourceFilesystem, destinationFilesystem         string
	sourceFilesystemID, destinationFilesystemID     int
	metadataPool                                    string
	sourceMetadataPoolID, destinationMetadataPoolID int64
	identityConfirmed                               bool
	sourceClient, destinationClient                 string
	destinationSite                                 string
}

// peerIdentity is the destination the owned peer must name.
func (p cephFSMirrorPair) peerIdentity() cephFSPeerIdentity {
	return cephFSPeerIdentity{ClientName: p.destinationClient, SiteName: p.destinationSite, FilesystemName: p.destinationFilesystem}
}

// cephFSMirrorPeer is the peer a mirror owns: its native UUID, empty when
// none is owned, and the destination identity of an import whose outcome is
// not yet known.
type cephFSMirrorPeer struct {
	id            string
	pendingImport *cephFSPeerIdentity
}

// peer_list in Tentacle's mgr mirroring/fs/snapshot_mirror.py reports
// UUID -> {client_name, site_name, fs_name}. site_name is the remote cluster
// name; unlike the daemon's status JSON, this command does not use cluster_name.
type cephFSPeerIdentity struct {
	ClientName     string `json:"client_name"`
	SiteName       string `json:"site_name"`
	FilesystemName string `json:"fs_name"`
}

// TODO(v2): Make the one-second scan interval opt-in. Existing Run calls would still compile but could take longer to discover directories.

// Run configures one-way directory snapshot mirroring between two
// existing filesystems and starts each initial cephfs-mirror in a separate
// container. NoInitialDaemons retains setup without launching a daemon. img is
// the mirror daemon image and is required: it must meet the cephfs (or all)
// role requirements, including cephfs-mirror and the ceph CLI used to query its
// local admin socket, and is refused when it is known to be another role of a
// cluster. The source cluster's CephFS image is the usual choice: it is the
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

func (mirror *Container) waitForDaemonRegistrations(ctx context.Context, count int) error {
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var lastErr error
	for {
		serviceData, err := mirror.pair.source.Ceph(waitCtx, "service", "dump", "--format", "json")
		var ownedIDs map[string]bool
		if err == nil {
			ownedIDs, err = cephFSMirrorOwnedInstanceIDs(serviceData, mirror.roster.sourceID)
			if err == nil && len(ownedIDs) != count {
				err = fmt.Errorf("owned native registered daemons=%d want=%d", len(ownedIDs), count)
			}
		}
		var data []byte
		if err == nil {
			data, err = mirror.pair.source.Ceph(waitCtx, "fs", "snapshot", "mirror", "daemon", "status")
		}
		if err == nil {
			var registered int
			registered, err = countCephFSMirrorRegistrations(data, mirror.pair.sourceFilesystem, mirror.peer.id, ownedIDs)
			if err == nil && registered == count {
				// Service reporting and directory policy discovery are independent
				// async paths. Verify every owned GID reached the policy before
				// adding any initial directory (zero assignments are expected).
				var watcherIDs map[string]bool
				watcherIDs, err = mirror.ownedFilesystemWatcherIDs(waitCtx)
				var distribution []byte
				if err == nil {
					distribution, err = mirror.pair.source.Ceph(waitCtx, "fs", "snapshot", "mirror", "show", "distribution", mirror.pair.sourceFilesystem)
				}
				if err == nil {
					err = cephFSMirrorPolicyKnowsInstances(distribution, watcherIDs)
				}
				if err == nil {
					return nil
				}
			}
			if err == nil {
				err = fmt.Errorf("native registered daemons=%d want=%d", registered, count)
			}
		}
		lastErr = err
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("wait for initial CephFS mirror daemon registrations (last observation: %v): %w", lastErr, waitCtx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func cephFSMirrorOwnedInstanceIDs(data []byte, sourceID string) (map[string]bool, error) {
	var serviceMap struct {
		Services map[string]struct {
			Daemons map[string]json.RawMessage `json:"daemons"`
		} `json:"services"`
	}
	if err := json.Unmarshal(data, &serviceMap); err != nil {
		return nil, fmt.Errorf("decode native CephFS mirror service map: %w", err)
	}
	ids := make(map[string]bool)
	for id, raw := range serviceMap.Services["cephfs-mirror"].Daemons {
		gid, err := strconv.ParseUint(id, 10, 64)
		if err != nil || gid == 0 {
			continue
		}
		var daemon struct {
			Metadata map[string]string `json:"metadata"`
		}
		if err := json.Unmarshal(raw, &daemon); err != nil {
			return nil, fmt.Errorf("decode native CephFS mirror service %s: %w", id, err)
		}
		if daemon.Metadata["id"] == sourceID {
			ids[id] = true
		}
	}
	return ids, nil
}

func (mirror *Container) loadFilesystemIdentity(ctx context.Context) error {
	mirror.pair.identityConfirmed = false
	source, err := readFilesystemIdentity(ctx, mirror.pair.source, mirror.pair.sourceFilesystem, "inspect mirrored filesystem identity")
	if err != nil {
		return fmt.Errorf("inspect mirrored source filesystem identity: %w", err)
	}
	data, err := mirror.pair.source.Ceph(ctx, "osd", "pool", "ls", "detail", "--format", "json")
	if err != nil {
		return fmt.Errorf("inspect mirrored filesystem metadata pool: %w", err)
	}
	var pools []struct {
		ID   *int64 `json:"pool_id"`
		Name string `json:"pool_name"`
	}
	if err := json.Unmarshal(data, &pools); err != nil {
		return fmt.Errorf("decode mirrored filesystem metadata pools: %w", err)
	}
	poolName := ""
	for _, pool := range pools {
		if pool.ID != nil && *pool.ID == source.metadataPool && pool.Name != "" {
			poolName = pool.Name
			break
		}
	}
	if poolName == "" {
		return fmt.Errorf("mirrored filesystem metadata pool ID %d was not found in native pool listing", source.metadataPool)
	}
	mirror.pair.sourceFilesystemID, mirror.pair.metadataPool, mirror.pair.sourceMetadataPoolID = source.id, poolName, source.metadataPool
	destination, err := readFilesystemIdentity(ctx, mirror.pair.destination, mirror.pair.destinationFilesystem, "inspect destination mirrored filesystem identity")
	if err != nil {
		return fmt.Errorf("inspect mirrored destination filesystem identity: %w", err)
	}
	mirror.pair.destinationFilesystemID, mirror.pair.destinationMetadataPoolID = destination.id, destination.metadataPool
	mirror.pair.identityConfirmed = true
	return nil
}

// ServiceDaemon's RADOS session and FSMirror's filesystem RADOS session have
// different GIDs. Resolve each owned process through its exact admin-socket
// rados_inst address and the native mirror index object's watcher list.
func (mirror *Container) ownedFilesystemWatcherIDs(ctx context.Context) (map[string]bool, error) {
	watchers, err := readWatchers(ctx, mirror.pair, "list mirrored filesystem watchers")
	if err != nil {
		return nil, err
	}
	ids := make(map[string]bool)
	for _, daemon := range mirror.roster.daemons {
		session, err := readDaemonSession(ctx, daemon, mirror.pair, "inspect filesystem session for mirror daemon "+daemon.DaemonName)
		if err != nil {
			return nil, err
		}
		if session.failed {
			return nil, fmt.Errorf("mirror daemon %s filesystem session is unavailable", daemon.DaemonName)
		}
		if _, exists := session.peers[mirror.peer.id]; !exists {
			return nil, fmt.Errorf("mirror daemon %s has not discovered its peer", daemon.DaemonName)
		}
		id := watchers[session.address]
		if id == "" {
			return nil, fmt.Errorf("mirror daemon %s filesystem session %q is not a native watcher", daemon.DaemonName, session.address)
		}
		if ids[id] {
			return nil, fmt.Errorf("owned mirror daemons share filesystem watcher instance %s", id)
		}
		ids[id] = true
	}
	if len(watchers) != len(ids) {
		return nil, fmt.Errorf("mirrored filesystem has %d native watchers but only %d belong to this fixture; wait for retired instances or remove foreign mirror processes", len(watchers), len(ids))
	}
	return ids, nil
}

func parseCephFSMirrorWatchers(data []byte) (map[string]string, error) {
	watchers := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 || !strings.HasPrefix(fields[0], "watcher=") || !strings.HasPrefix(fields[1], "client.") || !strings.HasPrefix(fields[2], "cookie=") {
			return nil, fmt.Errorf("invalid native CephFS mirror watcher entry %q", line)
		}
		address, id := strings.TrimPrefix(fields[0], "watcher="), strings.TrimPrefix(fields[1], "client.")
		gid, err := strconv.ParseUint(id, 10, 64)
		if err != nil || gid == 0 || address == "" {
			return nil, fmt.Errorf("invalid native CephFS mirror watcher identity %q", line)
		}
		if previous := watchers[address]; previous != "" && previous != id {
			return nil, fmt.Errorf("ambiguous native CephFS mirror watcher address %q", address)
		}
		watchers[address] = id
	}
	return watchers, nil
}

func cephFSMirrorPolicyKnowsInstances(data []byte, ids map[string]bool) error {
	var distribution struct {
		Mapping map[string]string `json:"mapping"`
	}
	if err := json.Unmarshal(data, &distribution); err != nil {
		return fmt.Errorf("decode native CephFS mirror policy distribution: %w", err)
	}
	if len(distribution.Mapping) != len(ids) {
		return fmt.Errorf("native CephFS mirror policy has %d instances; expected exactly %d current owned filesystem watchers", len(distribution.Mapping), len(ids))
	}
	for id := range ids {
		if _, present := distribution.Mapping[id]; !present {
			return fmt.Errorf("native CephFS mirror policy has not discovered owned instance %s", id)
		}
	}
	return nil
}

func countCephFSMirrorRegistrations(data []byte, filesystem, peerID string, ownedIDs map[string]bool) (int, error) {
	var statuses []struct {
		DaemonID    uint64 `json:"daemon_id"`
		Filesystems []struct {
			Name  string `json:"name"`
			Peers []struct {
				UUID string `json:"uuid"`
			} `json:"peers"`
		} `json:"filesystems"`
	}
	if err := json.Unmarshal(data, &statuses); err != nil {
		return 0, fmt.Errorf("decode native CephFS mirror daemon registrations: %w", err)
	}
	registered := make(map[uint64]bool)
	for _, status := range statuses {
		if !ownedIDs[strconv.FormatUint(status.DaemonID, 10)] {
			continue
		}
		for _, fs := range status.Filesystems {
			if fs.Name != filesystem {
				continue
			}
			for _, peer := range fs.Peers {
				if peer.UUID == peerID {
					registered[status.DaemonID] = true
				}
			}
		}
	}
	return len(registered), nil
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
// Native peer discovery and assignment are asynchronous. Redistributing existing
// directories depends on the native MGR; Ceph 20.2.4 raises a DirectoryState
// error during live expansion. Use RebalanceDirectories to explicitly reconcile
// this fixture's directory assignments after adding a process.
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
			return fmt.Errorf("create Docker client for CephFS manager networking: %w", err)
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
			return nil, fmt.Errorf("wait for a running owned active source Ceph manager (last observation: %v): %w", lastErr, err)
		}
		status, managers, err := observe(ctx)
		if canceled := ctx.Err(); canceled != nil {
			return nil, fmt.Errorf("wait for a running owned active source Ceph manager (last observation: available=%t active=%q gid=%d; error=%v): %w", status.Available, status.ActiveName, status.ActiveGID, err, canceled)
		}
		if err != nil {
			lastErr = fmt.Errorf("inspect source Ceph manager map: %w", err)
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
			return nil, fmt.Errorf("wait for a running owned active source Ceph manager (last observation: %v): %w", lastErr, ctx.Err())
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

// AddDirectory registers an absolute CephFS path for snapshot mirroring. Ceph
// rejects overlapping paths. The path refers to the filesystem root, not a
// container mount point. Registration does not create the directory or data.
// After an uncertain removal of this path, retry once the path leaves the
// native policy. The original filesystem names and native identities must
// still match.
//
//purpose:construction,condition
func (mirror *Container) AddDirectory(ctx context.Context, directory string) error {
	directory, err := normalizeMirrorDirectory(directory)
	if err != nil {
		return err
	}
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	if mirror.directories.releasePending(directory) {
		if err := mirror.confirmDirectoryAbsent(ctx, directory); err != nil {
			return err
		}
		if mirror.directories.settleAbsent(directory) {
			mirror.unlistDirectory(directory)
		}
	}
	// Even an uncertain native re-add invalidates the old cycle receipt; it
	// does not establish new ownership or advance the registration generation.
	if r := mirror.ops.directoryRemoval; r != nil && r.terminal() && r.directory == directory {
		r.superseded = true
	}
	mirror.ops.supersedeDirectoryAddition(directory)
	if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "add", mirror.pair.sourceFilesystem, directory); err != nil {
		return fmt.Errorf("add CephFS mirror directory %q: %w", directory, err)
	}
	mirror.registerDirectory(directory, true)
	return nil
}

// RemoveDirectory stops tracking a path, preserving its source and destination
// data and snapshots. Daemon updates are asynchronous; inspect mirror daemon
// status before assuming in-flight synchronization has stopped.
//
// Success means Ceph accepted the policy change; a sync in progress can still
// finish. Use BeginDirectoryRemoval to prove that the daemons released the
// directory. A pending tracked removal of the same path is retried instead.
// The original filesystem names and native identities must still match.
// The native remove is sent only once every directory that the native policy
// tracks is mapped or stalled, which includes an earlier removed directory
// having left the policy; a policy that stays busy for two minutes fails the
// call before anything is sent. A remove
// that failed or lost its reply is never sent again: a later call returns a
// retryable error naming the native state while the policy still tracks the
// path, even mapped, and succeeds once the path has left it.
//
// The native directory policy is read with the MGR command fs snapshot mirror
// ls. The fixture has no omap fallback. If the active source MGR does not
// list it, RemoveDirectory returns ceph.ErrNotImplemented before any change.
//
//purpose:condition,lifetime
func (mirror *Container) RemoveDirectory(ctx context.Context, directory string) error {
	directory, err := normalizeMirrorDirectory(directory)
	if err != nil {
		return err
	}
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardPendingAddition(); err != nil {
		return err
	}
	if r := mirror.ops.directoryRemoval; r != nil && r.directory == directory && !r.completed {
		if r.processQuiescenceAcknowledged {
			if !r.superseded && r.generation == mirror.directories.generation(directory) {
				return r.confirmAcknowledgedProcessPolicy(ctx)
			}
		} else {
			if err := r.checkHandle(); err != nil {
				return err
			}
			return r.resume(ctx)
		}
	}
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	if err := mirror.requireDirectoryList(ctx, fmt.Sprintf("remove CephFS mirror directory %q", directory)); err != nil {
		return err
	}
	if mirror.directories.releasePending(directory) {
		// This request makes even a temporary rebalance removal permanent.
		mirror.directories.markReleasePending(directory)
		// An earlier remove of this path was sent without an acknowledged
		// reply. It is not sent again; the call completes once the path has
		// left the native policy.
		if err := mirror.confirmDirectoryAbsent(ctx, directory); err != nil {
			return fmt.Errorf("remove CephFS mirror directory %q: %w", directory, err)
		}
	} else {
		if err := mirror.waitNativePolicyIdle(ctx); err != nil {
			return fmt.Errorf("remove CephFS mirror directory %q: %w", directory, err)
		}
		if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
			return err
		}
		mirror.ops.supersedeDirectoryAddition(directory)
		mirror.directories.markReleasePending(directory)
		if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "remove", mirror.pair.sourceFilesystem, directory); err != nil {
			return fmt.Errorf("remove CephFS mirror directory %q: %w", directory, err)
		}
	}
	mirror.forgetDirectory(directory)
	return nil
}

// RebalanceDirectories explicitly redistributes this fixture's directory
// policies among its current running daemons. It unregisters only owned paths,
// waits until the native MGR finishes releasing their assignments, and registers
// the same paths again. Files, snapshots, peer and auth entities are preserved.
// Replication of these paths pauses during reconciliation; this is a fixture
// operation, distinct from native daemon failure recovery. It can be used after
// AddDaemon; Ceph 20.2.4's native MGR fails to reshuffle already-assigned paths
// when another live daemon joins. Paths are removed one at a time while the
// native policy is idle, because removals sent back to back can deadlock the
// MGR's mirroring module.
// Every current member must be running; remove stopped members first. Intended
// membership is retained on partial CLI failure so a fresh-context retry can
// recover. If rebalance's own temporary remove loses its reply, retry once
// that path leaves the native policy. A path pending an explicit RemoveDirectory
// is excluded from rebalance while still tracked and forgotten once absent.
// The other owned paths can be redistributed when the native policy is idle.
// Caller-added policies and other filesystems are not modified. Each native
// change requires the original filesystem names and identities to match.
//
// The deadlock: the MGR's mirroring module holds its policy lock while a
// removal waits for a RADOS write, and the acknowledgement of an earlier
// release, which needs that lock, runs on the same librados callback strand, so
// with Ceph 20.2.4 and 19.2.5 fs snapshot mirror remove, ls, dirmap and show
// distribution stop answering for the filesystem until the active MGR restarts
// (ceph mgr fail). The fixture removes a path only while every tracked
// directory is mapped (or stalled with no daemon running), here as in
// RemoveDirectory and BeginDirectoryRemoval; it cannot fence a
// daemon that joins, restarts or times out, or another client that changes
// directories meanwhile. Failover from a dead daemon to a survivor works
// without it.
//
// The native directory policy is read with the MGR command fs snapshot mirror
// ls. The fixture has no omap fallback. If the active source MGR does not
// list it, RebalanceDirectories returns ceph.ErrNotImplemented before any change.
//
//purpose:condition
func (mirror *Container) RebalanceDirectories(ctx context.Context) error {
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if mirror.peer.id == "" {
		return servicehook.Invalid(errors.New("CephFS mirror is not initialized"))
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	if err := mirror.requireDirectoryList(ctx, "rebalance CephFS mirror directories"); err != nil {
		return err
	}
	if len(mirror.directories.pendingRelease) != 0 {
		tracked, err := mirror.nativePolicyDirectories(ctx)
		if err != nil {
			return err
		}
		if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
			return err
		}
		for directory := range mirror.directories.pendingRelease {
			if !slices.Contains(tracked, directory) {
				mirror.forgetDirectory(directory)
			}
		}
	}
	directories := mirror.directories.rebalancePaths()
	if len(directories) == 0 {
		return nil
	}
	if err := mirror.roster.requireRunning("CephFS directory rebalance"); err != nil {
		return err
	}
	if err := mirror.waitForDaemonRegistrations(ctx, len(mirror.roster.daemons)); err != nil {
		return err
	}
	pending := mirror.directories.rebalanceReleaseSet()
	return rebalanceCephFSMirrorDirectories(ctx, directories, mirror.nativePolicyDirectories, mirror.nativePolicyState,
		func(commandCtx context.Context, operation, directory string) error {
			if err := mirror.confirmDirectoryFilesystems(commandCtx); err != nil {
				if operation == "remove" {
					delete(pending, directory) // the helper recorded intent, but no remove was sent
				}
				return err
			}
			mirror.ops.supersedeDirectoryAddition(directory)
			_, err := mirror.pair.source.Ceph(commandCtx, "fs", "snapshot", "mirror", operation, mirror.pair.sourceFilesystem, directory)
			if err == nil && operation == "add" {
				mirror.registerDirectory(directory, false)
			}
			return err
		}, pending, 500*time.Millisecond)
}

func (mirror *Container) originalDirectoryFilesystemNames() bool {
	return mirror.pair.sourceFilesystem != "" && mirror.pair.destinationFilesystem != ""
}

func (mirror *Container) confirmDirectoryFilesystems(ctx context.Context) error {
	if !mirror.originalDirectoryFilesystemNames() || !mirror.pair.identityConfirmed || mirror.pair.source == nil || mirror.pair.destination == nil {
		return cephFSObserveGuard("CephFS mirror original directory filesystem descriptors or identities are unavailable or changed")
	}
	if err := mirror.checkCephFSOriginalFilesystemIdentities(ctx, "read original CephFS directory filesystem", "CephFS original directory filesystem or metadata pool identity differs"); err != nil {
		return err
	}
	if !mirror.originalDirectoryFilesystemNames() {
		return cephFSObserveGuard("CephFS mirror directory filesystem descriptors changed during confirmation")
	}
	return ctx.Err()
}

// confirmDirectoryAbsent checks the outcome of a previously dispatched remove
// before another explicit mutation of the same path.
func (mirror *Container) confirmDirectoryAbsent(ctx context.Context, directory string) error {
	tracked, err := mirror.nativePolicyDirectories(ctx)
	if err != nil {
		return err
	}
	if slices.Contains(tracked, directory) {
		return uncertainRemoval(ctx, mirror, directory)
	}
	return mirror.confirmDirectoryFilesystems(ctx)
}

// directoryListCommand lists the directories of a filesystem's native
// mirroring policy. The mirroring module has it from Squid 19.2.4; no other
// command of the module reports the whole policy, including a removed
// directory that it still tracks until a daemon acknowledges the release.
var directoryListCommand = []string{"fs", "snapshot", "mirror", "ls"}

// requireDirectoryList refuses operation with ceph.ErrNotImplemented, before
// any change, when the source cluster's active MGR does not list
// directoryListCommand. The source cluster's command list is read once
// and reused (see mgrcommand.Listed).
func (mirror *Container) requireDirectoryList(ctx context.Context, operation string) error {
	listed, err := mgrcommand.Listed(ctx, mirror.pair.source, directoryListCommand...)
	if err != nil {
		return fmt.Errorf("%s: source cluster: %w", operation, err)
	}
	if listed {
		return nil
	}
	gap := &ceph.OperationError{Kind: ceph.ErrNotImplemented, Op: operation, Target: "source cluster", Capability: "directory policy lookup without " + strings.Join(directoryListCommand, " "),
		Err: errors.New("the fixture reads directory policy with fs snapshot mirror ls (Reef from 18.2.5, Squid 19.2.4 and later), which the active MGR does not list")}
	if facts, err := ceph.FactsOf(mirror.pair.source); err == nil {
		gap.Version = facts.CephVersion
	}
	return gap
}

// nativePolicyDirectories lists the directories that the source filesystem's
// native mirroring policy tracks.
func (mirror *Container) nativePolicyDirectories(ctx context.Context) ([]string, error) {
	data, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "ls", mirror.pair.sourceFilesystem)
	if err != nil {
		return nil, fmt.Errorf("list CephFS mirror directories: %w", err)
	}
	tracked, err := decodeCephFSDirectoryPolicy(data)
	if err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(tracked)), nil
}

// nativePolicyState returns the state of directory in the native mirroring
// policy, as readDirectoryMapping reads it, or an error matching
// fs.ErrNotExist once the policy no longer tracks it.
func (mirror *Container) nativePolicyState(ctx context.Context, directory string) (string, error) {
	mapping, err := readDirectoryMapping(ctx, mirror.pair, directory)
	return mapping.State, err
}

// waitNativePolicyIdle is the admission of a single native directory remove,
// as rebalanceCephFSMirrorDirectories admits each of its own: it waits until
// every directory that the native policy tracks is mapped or stalled. A
// directory being acquired, released or shuffled has a daemon acknowledgement
// on its way, and a directory removed earlier stays in the policy, unmapping,
// until its own acknowledgement and mapping removal are done; a remove sent
// meanwhile can deadlock the MGR's mirroring module. Container.mu is held.
func (mirror *Container) waitNativePolicyIdle(ctx context.Context) error {
	_, err := waitCephFSMirrorPolicyIdle(ctx, mirror.nativePolicyDirectories, mirror.nativePolicyState, 500*time.Millisecond)
	return err
}

// The intent slice is deliberately unchanged throughout partial mutation. A
// retry first drains whichever owned paths currently exist, then restores all.
//
// The native mirroring module holds its policy lock while a remove waits for
// a RADOS write, and that write's completion runs on the same librados
// callback strand as the acknowledgements of directory acquires and releases,
// which take the policy lock too. An acknowledgement that arrives during the
// wait blocks the strand, and the remove never returns. So each remove starts
// only while every tracked directory is idle, and the next waits until the
// previous directory has left the policy.
func rebalanceCephFSMirrorDirectories(ctx context.Context, intent []string, list func(context.Context) ([]string, error), state func(context.Context, string) (string, error), mutate func(context.Context, string, string) error, pending map[string]bool, interval time.Duration) error {
	for _, directory := range intent {
		current, err := waitCephFSMirrorPolicyIdle(ctx, list, state, interval)
		if err != nil {
			return err
		}
		if !slices.Contains(current, directory) {
			continue
		}
		if pending[directory] {
			// An earlier remove was sent and failed or lost its reply. A policy
			// that still tracks the path, even mapped, does not prove that the
			// MGR dropped it: it can still wait behind the module's policy lock.
			return fmt.Errorf("release owned CephFS mirror directory %q: %w: the native policy still tracks it", directory, errCephFSUncertainRemoval)
		}
		pending[directory] = true
		if err := mutate(ctx, "remove", directory); err != nil {
			return fmt.Errorf("release owned CephFS mirror directory %q: %w", directory, err)
		}
		if err := waitCephFSMirrorDirectoryReleased(ctx, list, directory, interval); err != nil {
			return err
		}
	}
	for _, directory := range intent {
		delete(pending, directory)
	}
	for _, directory := range intent {
		if err := mutate(ctx, "add", directory); err != nil {
			return fmt.Errorf("restore owned CephFS mirror directory %q: %w", directory, err)
		}
	}
	return nil
}

// waitCephFSMirrorPolicyIdle waits until no tracked directory has a policy
// action in flight and returns the tracked directories. A "stalled" directory
// waits for a daemon with no action pending. A directory that leaves the
// policy while it is inspected is idle and not returned, so a removal that
// completes meanwhile is not sent again.
func waitCephFSMirrorPolicyIdle(ctx context.Context, list func(context.Context) ([]string, error), state func(context.Context, string) (string, error), interval time.Duration) ([]string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var busy string
	for {
		current, err := list(waitCtx)
		if err != nil {
			return nil, err
		}
		busy = ""
		tracked := make([]string, 0, len(current))
		for _, directory := range current {
			value, err := state(waitCtx, directory)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if value != "mapped" && value != "stalled" {
				busy = directory + " is " + value
				break
			}
			tracked = append(tracked, directory)
		}
		if busy == "" {
			return tracked, nil
		}
		select {
		case <-waitCtx.Done():
			return nil, fmt.Errorf("wait for idle native CephFS mirror policy (%s): %w", busy, waitCtx.Err())
		case <-time.After(interval):
		}
	}
}

// waitCephFSMirrorDirectoryReleased waits until the native policy no longer
// tracks directory: its release was acknowledged and its mapping removed.
func waitCephFSMirrorDirectoryReleased(ctx context.Context, list func(context.Context) ([]string, error), directory string, interval time.Duration) error {
	drainCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		current, err := list(drainCtx)
		if err != nil {
			return err
		}
		if !slices.Contains(current, directory) {
			return nil
		}
		select {
		case <-drainCtx.Done():
			return fmt.Errorf("wait for native CephFS mirror directory %q release: %w", directory, drainCtx.Err())
		case <-time.After(interval):
		}
	}
}

// PeerIDs lists configured source filesystem peers in UUID order. These are
// monitor policies, not a guarantee that daemon synchronization has stopped.
// The original filesystem names and native identities must still match.
//
//purpose:observation
func (mirror *Container) PeerIDs(ctx context.Context) ([]string, error) {
	if err := mirror.lock(ctx); err != nil {
		return nil, err
	}
	defer mirror.mu.Unlock()
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return nil, err
	}
	peers, err := mirror.peerRecords(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func (mirror *Container) peerRecords(ctx context.Context) (map[string]cephFSPeerIdentity, error) {
	if mirror.pair.source == nil {
		return nil, servicehook.Invalid(errors.New("CephFS mirror is not initialized"))
	}
	return readPeerList(ctx, mirror.pair, "list CephFS mirror peers")
}

// RemovePeer unregisters only the peer this mirror bootstrapped. It requires
// the peer UUID so a stale request cannot remove a replacement. It preserves
// destination data, snapshots and credentials. Daemon changes are asynchronous;
// policy acknowledgement does not prove native replayer teardown. For a retained
// strict same-session drain receipt, use BeginPeerRemoval and WaitDrained.
// The original filesystem names and native identities must still match.
//
//purpose:condition,lifetime
func (mirror *Container) RemovePeer(ctx context.Context, id string) error {
	if err := mirror.lock(ctx); err != nil {
		return err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardPendingAddition(); err != nil {
		return err
	}
	if mirror.ops.peerRemoval != nil && mirror.ops.peerRemoval.scope.peerID == id && !mirror.ops.peerRemoval.completed {
		if mirror.ops.peerRemoval.processQuiescenceAcknowledged {
			return mirror.ops.peerRemoval.confirmAcknowledgedProcessPolicy(ctx)
		}
		if err := mirror.ops.peerRemoval.checkHandle(); err != nil {
			return err
		}
		return mirror.ops.peerRemoval.resume(ctx)
	}
	if err := mirror.ops.guardAnyPending(); err != nil {
		return err
	}
	if id == "" || id != mirror.peer.id {
		return cephFSRefusal("CephFS mirror does not own this peer")
	}
	if err := mirror.confirmDirectoryFilesystems(ctx); err != nil {
		return err
	}
	mirror.ops.supersedePeerDirectoryAddition(id)
	if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "peer_remove", mirror.pair.sourceFilesystem, id); err != nil {
		return fmt.Errorf("remove CephFS mirror peer: %w", err)
	}
	mirror.peer.id = ""
	return nil
}

// RebootstrapPeer creates a new destination token and imports it into the same
// source filesystem, retaining previously mirrored snapshots. The destination
// and credentials are those configured during construction. Ceph currently
// supports one peer, so existing source policies are refused rather than taken
// over. After RemovePeer, callers must first verify daemon synchronization has
// stopped as described in the CephFS mirroring documentation.
// If import or its subsequent peer lookup fails, retry with a fresh context.
// A pending import is reconciled only against the exact destination identity
// this mirror attempted to bootstrap, using the server-assigned peer UUID.
// Current source MGR candidates receive peer-network access before import,
// including replacements added after the mirror was constructed.
//
//purpose:condition
func (mirror *Container) RebootstrapPeer(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := mirror.lock(ctx); err != nil {
		return "", err
	}
	defer mirror.mu.Unlock()
	if err := mirror.ops.guardAnyPending(); err != nil {
		return "", err
	}
	if err := mirror.confirmCephFSRefreshHandle(false); err != nil {
		return "", err
	}
	if err := mirror.checkCephFSRefreshFilesystems(ctx); err != nil {
		return "", err
	}
	if err := mirror.attachManagers(ctx); err != nil {
		return "", err
	}
	peers, err := mirror.peerRecords(ctx)
	if err != nil {
		return "", err
	}
	if len(peers) != 0 {
		if mirror.peer.pendingImport == nil {
			return "", servicehook.Invalid(errors.New("remove the existing CephFS mirror peer before bootstrapping"))
		}
		return mirror.reconcilePendingPeer(peers)
	}
	expected := mirror.peer.pendingImport
	if expected == nil {
		identity := mirror.pair.peerIdentity()
		expected = &identity
	}
	token, err := mirror.createPeerBootstrapToken(ctx, expected)
	if err != nil {
		return "", err
	}
	// An error from Exec cannot prove the manager did not apply the command.
	// Keep the attempted identity before import, including on import failure.
	mirror.peer.pendingImport = expected
	if _, err := mirror.pair.source.Ceph(ctx, "fs", "snapshot", "mirror", "peer_bootstrap", "import", mirror.pair.sourceFilesystem, token); err != nil {
		return "", cephFSObserveQuery("import destination CephFS peer", err)
	}
	if err := mirror.checkCephFSRefreshFilesystems(ctx); err != nil {
		return "", err
	}
	peers, err = mirror.peerRecords(ctx)
	if err != nil {
		return "", err
	}
	return mirror.reconcilePendingPeer(peers)
}

// createPeerBootstrapToken creates a destination peer bootstrap token for
// expected and rewrites it to carry the destination's current monitors: the
// MGR's warm rados client can report its old mon_host even after all MONs
// roll. The filesystems are rechecked before and after the monitor read and
// the context last. Container.mu is held.
func (mirror *Container) createPeerBootstrapToken(ctx context.Context, expected *cephFSPeerIdentity) (string, error) {
	bootstrap, err := mirror.pair.destination.Ceph(ctx, "fs", "snapshot", "mirror", "peer_bootstrap", "create",
		expected.FilesystemName, expected.ClientName, expected.SiteName)
	if err != nil {
		return "", cephFSObserveQuery("create destination CephFS peer bootstrap token", err)
	}
	var token struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(bootstrap, &token); err != nil || token.Token == "" {
		return "", errors.New("destination did not return a valid CephFS peer bootstrap token")
	}
	if err := mirror.confirmCephFSRefreshHandle(false); err != nil {
		return "", err
	}
	if err := mirror.checkCephFSRefreshFilesystems(ctx); err != nil {
		return "", err
	}
	observer, err := ceph.Observe(mirror.pair.destination)
	if err != nil {
		return "", err
	}
	monitors, err := mirror.readCephFSRemoteMonitorIdentity(ctx, observer.MonitorBootstrapAddresses)
	if err != nil {
		return "", err
	}
	normalized, err := normalizeCephFSBootstrapToken(token.Token, mirror.pair.peerIdentity(), monitors)
	if err != nil {
		return "", err
	}
	if err := mirror.checkCephFSRefreshFilesystems(ctx); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return normalized, nil
}

// Called under mirror.mu. A failed match retains the pending identity so a
// later retry can recover, but never grants ownership of an unrelated peer.
func (mirror *Container) reconcilePendingPeer(peers map[string]cephFSPeerIdentity) (string, error) {
	id, err := matchPendingCephFSPeer(peers, mirror.peer.pendingImport)
	if err != nil {
		return "", err
	}
	if mirror.peer.id != id {
		mirror.ops.peerGeneration++
	}
	mirror.peer.id = id
	mirror.peer.pendingImport = nil
	return id, nil
}

func matchPendingCephFSPeer(peers map[string]cephFSPeerIdentity, expected *cephFSPeerIdentity) (string, error) {
	if expected == nil || expected.ClientName == "" || expected.SiteName == "" || expected.FilesystemName == "" {
		return "", errors.New("no CephFS peer import is pending")
	}
	if len(peers) != 1 {
		return "", fmt.Errorf("pending CephFS bootstrap has %d peers, want one", len(peers))
	}
	for id, observed := range peers {
		if observed != *expected {
			return "", errors.New("existing CephFS peer does not match this pending bootstrap destination")
		}
		return id, nil
	}
	return "", errors.New("pending CephFS bootstrap peer disappeared")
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
		return config, fmt.Errorf("CephFS %w", err)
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
