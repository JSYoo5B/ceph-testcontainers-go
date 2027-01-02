package cephfs

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// Config creates one named filesystem with dedicated pools and MDS
// daemons. Name defaults to tc-cephfs, ActiveMDS to one, and StandbyMDS to zero.
// Omitted pool names become <Name>-metadata and <Name>-data. Metadata and the
// default data pool must be replicated; additional pools may use erasure coding
// with AllowOverwrites. Each pool defaults to application=cephfs. Directory
// layouts select additional pools after filesystem creation. StandbyReplay
// assigns up to one journal follower per active rank; extra standbys stay idle.
//
// Name is letters, digits, _, . or -, starting with a letter or _.
// ActiveMDS (max_mds) is 1 to 256, and StandbyReplay needs StandbyMDS of at
// least one. Every pool gets application=cephfs and another application is
// refused; pools and OSD placements are validated before anything is created.
// The default data pool also stores inode backtraces and cannot be detached;
// additional pools are selected through subvolume, group or clone DataPool
// fields or directory layouts.
//
// While a NoInitialMDS filesystem is cold its descriptor has a nil embedded
// container and an empty MDSs; do not call promoted container methods on it.
// WaitReady waits until its deadline, a fresh libcephfs mount fails after
// client_mount_timeout with errno 110 (ETIMEDOUT) and Ceph reports
// MDS_ALL_DOWN. ScaleMDS(ctx, 1, 0) starts the first MDS; after that the
// filesystem behaves like any other.
type Config struct {
	Name                string
	MetadataPool        ceph.PoolConfig
	DataPool            ceph.PoolConfig
	AdditionalDataPools []ceph.PoolConfig
	ActiveMDS           int
	// NoInitialMDS creates the filesystem/pools without a metadata daemon.
	// ActiveMDS and StandbyMDS must be omitted and StandbyReplay false.
	// The first ScaleMDS must request 1 active / 0 standby; later scale is ordinary.
	NoInitialMDS  bool
	StandbyMDS    int
	StandbyReplay bool
}

// MDS is an owned metadata daemon. ID is its static Ceph daemon name;
// Filesystem.MDSStatus reports its current rank and GID in an
// MDSDaemonStatus. Stop/Start can inject failures.
// Cluster termination removes stopped and partially initialized daemons too.
//
// On a ceph.AddressDualStack cluster every MDS advertises a concrete IPv4 and
// IPv6 address, IPv4 first; ms_bind_prefer_ipv4 = false in its [mds.<ID>]
// section of a ceph.WithConfigFile file makes clients use IPv6.
// Use Filesystem.ScaleMDS or Filesystem.Remove for managed removal. The embedded Terminate deletes only
// the Docker container. It leaves fixture inventory and native membership
// behind, and subsequent Stop or Start can fail on the missing container.
type MDS struct {
	testcontainers.Container
	// DaemonName is a copy of the static native name. Edits do not select another daemon.
	DaemonName string
	// Deprecated: As of v1.3.0, use DaemonName. An edited ID can still fail identity checks.
	ID             string
	FilesystemName string
	identity       *cephFSMDSIdentity
}

// Filesystem describes one filesystem and embeds its first MDS container
// for compatibility with Start. MDSs exposes every owned metadata daemon.
// The cluster owns their lifetime. Clients use libcephfs through WithClient
// without a kernel or FUSE mount on the host.
//
// FilesystemName is what clients pass as libcephfs filesystem_name. The
// embedded container is nil while a NoInitialMDS filesystem is cold and moves
// to a surviving daemon when the original is retired; use MDSs for the
// topology. Calling the promoted Terminate directly removes only that
// embedded MDS container. It does not remove the filesystem or retire the
// MDS from the fixture inventory. Terminate the cluster for full cleanup.
//
// Admitted operations share a setup gate across all filesystems of this
// cluster. Even a native quiesce --await-for holds it. Calls wait within the
// caller's context; a call canceled while waiting returns without changing Ceph
// and can be retried. The Ceph CLI has no compare-and-swap for these resources,
// so external ceph fs edits must not run on the same resources while a fixture
// operation is in progress. Termination removes the owned resources; explicit
// cleanup is for tests that assert removal or inspect intermediate state.
type Filesystem struct {
	testcontainers.Container
	FilesystemName      string
	MetadataPool        string
	DataPool            string
	AdditionalDataPools []string
	// fsHandle binds the filesystem to its foundation core: the cluster, the
	// authoritative name and the native pool identity; see fsbase.Core.
	fsHandle
	// config is the validated setup configuration; only its MDS counts change
	// afterwards, written by the fleet's scale with setupMu and the cluster
	// mutex held.
	config Config
	// Setup and removal hold setupMu while updating these cleanup records.
	createdPools   []*ceph.Pool
	fsNewAttempted bool
	// mds is the MDS state the fleet owns; see mdsState.
	mds mdsState
}

// MDSDaemonStatus records one metadata daemon's current native FSMap
// identity. GID changes after process restart. Ordinary standbys have rank -1;
// replay standbys follow the rank they would replace. Owned identifies this
// fixture's daemons.
type MDSDaemonStatus struct {
	Name  string `json:"name"`
	Rank  int    `json:"rank"`
	GID   uint64 `json:"gid"`
	State string `json:"state"`
	Owned bool   `json:"owned"`
}

// MDSStatus is the former name of MDSDaemonStatus. Filesystem.MDSStatus,
// which returns a FilesystemStatus, keeps its name.
//
// Deprecated: As of v1.1.0, use MDSDaemonStatus.
type MDSStatus = MDSDaemonStatus

// FilesystemStatus contains active ranks and this fixture's ordinary/replay
// standbys. Standbys belonging to another filesystem are never counted.
type FilesystemStatus struct {
	FilesystemName string
	FilesystemID   int64
	MaxMDS         int
	Active         []MDSDaemonStatus
	Standby        []MDSDaemonStatus
	StandbyReplay  []MDSDaemonStatus
}

// startFilesystem creates dedicated pools and ActiveMDS+StandbyMDS daemons
// with filesystem affinity. Every pool and OSD placement is validated before
// mutations. Existing filesystems are rejected instead of modified. Creating a
// second filesystem enables Ceph's global enable_multiple flag; the existing
// default filesystem and its configuration are preserved.
//
// Customizers apply to each MDS and must preserve its identity, config, keyring,
// entrypoint and networking. A non-nil result with an error identifies attempted
// resources; the cluster owns cleanup, including partial daemon startup.
func startFilesystem(ctx context.Context, c *ceph.Container, config Config, opts ...testcontainers.ContainerCustomizer) (*Filesystem, error) {
	facts, err := ceph.FactsOf(c)
	if err != nil {
		return nil, err
	}
	if facts.Images.CephFS == "" || facts.Images.Client == "" {
		return nil, servicehook.Invalid(fmt.Errorf("cephfs and client images are required before filesystem setup"))
	}

	config = resolveFilesystemDefaults(c, config)
	config, err = normalizeCephFSConfig(config)
	if err != nil {
		return nil, fmt.Errorf("configure cephfs: %w", err)
	}
	if err := clusterutil.LockMutex(ctx, &filesystems(c).setupMu); err != nil {
		return nil, err
	}
	defer filesystems(c).setupMu.Unlock()
	if err := validatePoolPlacement(ctx, c, config); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	existing, err := readExistingFilesystems(ctx, c, config.Name)
	if err != nil {
		return nil, err
	}
	monitors, err := fsbase.ReadMonitorRelease(ctx, c)
	if err != nil {
		return nil, fmt.Errorf("check the MONs before cephfs setup: %w", err)
	}
	if err := checkStandbyIsolation(monitors.String(), len(existing.Filesystems)+1); err != nil {
		return nil, err
	}
	fs := newFilesystem(c, config, opts)
	var coldFSID string
	if config.NoInitialMDS {
		coldFSID, err = readColdFSID(ctx, fs.base().Volumes(), nil)
		if err != nil {
			return nil, err
		}
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return nil, err
	}
	if _, exists := filesystems(c).byName[config.Name]; exists || servicehook.Closed(c) {
		servicehook.Unlock(c)
		return nil, servicehook.Invalid(fmt.Errorf("cephfs filesystem %q setup was already attempted or the cluster is terminated", config.Name))
	}
	filesystems(c).byName[config.Name] = fs
	servicehook.Unlock(c)
	if err := fs.createNative(ctx, config, existing, monitors); err != nil {
		return fs, err
	}
	if config.NoInitialMDS {
		if err := fs.fleet().captureColdMDS(ctx, coldFSID); err != nil {
			return fs, err
		}
		return fs, nil
	}
	for i := range config.ActiveMDS + config.StandbyMDS {
		if err := fs.fleet().startMDS(ctx); err != nil {
			return fs, fmt.Errorf("run cephfs MDS %d: %w", i, err)
		}
	}
	if err := fs.WaitReady(ctx); err != nil {
		return fs, err
	}
	return fs, nil
}

// withoutStandbyIsolation matches the releases whose MON has no
// refuse_standby_for_another_fs flag.
var withoutStandbyIsolation = regexp.MustCompile(`^(17\.2\.[0-8]|18\.2\.[0-2])$`)

// singleFSOnly reports a MON release without standby isolation. A single
// filesystem has no other ranks to steal its standbys. Every Start checks the
// release again, because the MONs can have been replaced.
func singleFSOnly(release string) bool {
	return withoutStandbyIsolation.MatchString(release)
}

func checkStandbyIsolation(release string, count int) error {
	if count > 1 && singleFSOnly(release) {
		return &ceph.OperationError{Kind: ceph.ErrUnsupported, Op: "create multiple CephFS filesystems", Target: "cluster", Version: release, Capability: "refuse_standby_for_another_fs", Err: errors.New("MON cannot isolate standbys across filesystems")}
	}
	return nil
}

// readExistingFilesystems reads the FSMap before setup and refuses a
// filesystem of the same name.
func readExistingFilesystems(ctx context.Context, c *ceph.Container, name string) (fsbase.FSMap, error) {
	data, err := c.Ceph(ctx, "fs", "dump", "--format", "json")
	if err != nil {
		return fsbase.FSMap{}, fmt.Errorf("check existing cephfs filesystems: %w", err)
	}
	existing, err := fsbase.DecodeFSMap(data)
	if err != nil {
		return existing, fmt.Errorf("decode existing cephfs filesystems: %w", err)
	}
	for _, fs := range existing.Filesystems {
		if fs.MDSMap.Name == name {
			return existing, servicehook.Invalid(fmt.Errorf("cephfs filesystem %q already exists", name))
		}
	}
	return existing, nil
}

// createNative creates the registered filesystem's pools and native
// filesystem, applies its policy and records its native pool identity before
// any MDS starts. Setup held. config is the validated setup configuration and
// existing and monitors are the FSMap and the MON release read before
// registration.
func (fs *Filesystem) createNative(ctx context.Context, config Config, existing fsbase.FSMap, monitors fsbase.MonitorRelease) error {
	for _, pool := range cephFSConfiguredPools(config) {
		created, err := fs.base().Cluster().CreatePool(ctx, pool)
		if created != nil {
			fs.createdPools = append(fs.createdPools, created)
			if err != nil {
				// Bind a partially configured pool while this setup still owns
				// the operation. A rule alone has no native pool ID to bind.
				_, _ = created.Status(ctx)
			}
		}
		if err != nil {
			return fmt.Errorf("create cephfs pool: %w", err)
		}
	}
	if len(existing.Filesystems) > 0 && !existing.FeatureFlags.EnableMultiple {
		if _, err := fs.base().Cluster().Ceph(ctx, "fs", "flag", "set", "enable_multiple", "true"); err != nil {
			return fmt.Errorf("enable multiple cephfs filesystems: %w", err)
		}
	}
	// Set rank counts at creation, avoiding a later max_mds change while the
	// filesystem has no active daemon. Ceph 20.2.4's inline replay/affinity setters
	// look up an FSMap entry before fs-new commits it, so apply those afterward.
	// Ceph 19 has no inline setters; it sets the counts right after fs new,
	// still before any MDS starts.
	settings := [][2]string{
		{"allow_standby_replay", strconv.FormatBool(config.StandbyReplay)},
	}
	if !singleFSOnly(monitors.String()) {
		settings = append(settings, [2]string{"refuse_standby_for_another_fs", "true"})
	}
	create := []string{"fs", "new", config.Name, fs.MetadataPool, fs.DataPool}
	counts := [][2]string{{"max_mds", strconv.Itoa(config.ActiveMDS)}, {"standby_count_wanted", strconv.Itoa(config.StandbyMDS)}}
	if monitors.Before(20) {
		settings = append(counts, settings...)
	} else {
		create = append(create, "set", counts[0][0], counts[0][1], counts[1][0], counts[1][1])
	}
	fs.fsNewAttempted = true
	if _, err := fs.base().Cluster().Ceph(ctx, create...); err != nil {
		return fmt.Errorf("create cephfs: %w", err)
	}
	if err := fs.base().CaptureNativePools(ctx); err != nil {
		return fmt.Errorf("capture created cephfs identity: %w", err)
	}
	for _, setting := range settings {
		if _, err := fs.base().Cluster().Ceph(ctx, "fs", "set", config.Name, setting[0], setting[1]); err != nil {
			return fmt.Errorf("set cephfs %s: %w", setting[0], err)
		}
	}
	for _, pool := range fs.AdditionalDataPools {
		if _, err := fs.base().Cluster().Ceph(ctx, "fs", "add_data_pool", config.Name, pool); err != nil {
			return fmt.Errorf("add cephfs data pool %q: %w", pool, err)
		}
	}
	return nil
}
