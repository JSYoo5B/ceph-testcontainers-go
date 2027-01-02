package cephfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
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

// daemons is MDSs.
func (f mdsFleet) daemons() []*MDS {
	if f.core.Cluster() != nil {
		servicehook.Lock(f.core.Cluster())
		defer servicehook.Unlock(f.core.Cluster())
	}
	return f.mds.roster.snapshot()
}

// MDSs returns a snapshot of this filesystem's owned daemons in creation order.
// This local snapshot waits for concurrent topology edits to finish.
// Its slice-only signature cannot report cancellation or distinguish it
// from an empty inventory.
//
//purpose:observation
func (fs *Filesystem) MDSs() []*MDS {
	if fs == nil {
		return nil
	}
	return fs.fleet().daemons()
}

// ScaleMDS changes the active/standby daemon counts of this existing filesystem
// without recreating its pools or data. Active must be 1..256 and Standby must
// be non-negative. Additional MDSs preserve the initial customizers and affinity
// and start from the cluster's CephFS image; AddMDS starts one from another image.
// Ceph hands retired ranks back to standbys before this method stops surplus
// owned daemons. Ordinary standbys are removed before replay followers.
//
// The explicit topology request acknowledges Ceph's max_mds health-warning
// confirmation (--yes-i-really-mean-it) in this disposable fixture. Run scaling
// with healthy owned daemons and without concurrent external failure injection
// or FSMap edits. An error retains desired counts and every partial resource for
// cluster cleanup; it never deletes the filesystem, its pools or file data.
// Scaling to zero standby leaves the filesystem's replay preference unchanged.
// Growing the active ranks of a filesystem with standby replay turns
// allow_standby_replay off meanwhile; a scale that fails turns it on again, and
// the next one retries if that failed too.
// A wait of the scale that times out names the daemons that it last saw. A
// removed or recreated filesystem and a terminated cluster end it at once with
// ceph.ErrInvalidRequest.
//
//purpose:construction,condition
func (fs *Filesystem) ScaleMDS(ctx context.Context, active, standby int) (returnErr error) {
	if err := validateMDSCounts(active, standby); err != nil {
		return err
	}
	if fs == nil {
		return errNilCluster
	}
	return fs.fleet().scale(ctx, active, standby)
}

// MDSStatus reads one native FSMap, so rank ownership and standby state come
// from the same epoch. The registered handle and its captured filesystem and
// original pool IDs must still match. Active ranks include external daemons
// with Owned=false; standby lists contain only this fixture's daemons with matching affinity.
// A nil filesystem, a terminated cluster, a filesystem that was removed or
// has no native identity, one that a complete FSMap no longer lists and one
// recreated under the same name are ceph.ErrInvalidRequest.
//
//purpose:observation
func (fs *Filesystem) MDSStatus(ctx context.Context) (*FilesystemStatus, error) {
	if fs == nil {
		return nil, errNilCluster
	}
	return fs.fleet().status(ctx)
}

// WaitReady waits for all configured ranks to be owned and active and all
// configured standbys to register. Replay mode also waits for journal followers.
// After a standby takes over a failed active daemon, use MDSStatus to check
// recovered ranks or restart a daemon before WaitReady; readiness includes the
// requested standby capacity.
//
// The wait ends with its context or after the cluster's startup timeout, and
// its error names the daemons that it last saw. A removed or recreated
// filesystem and a terminated cluster end it at once with
// ceph.ErrInvalidRequest.
//
//purpose:observation
func (fs *Filesystem) WaitReady(ctx context.Context) error {
	if fs == nil {
		return errNilCluster
	}
	return fs.fleet().waitReady(ctx)
}

// mdsSnapshot bounds topology admission for context-taking operations. It keeps
// descriptor identity and creation order, including retained cleanup handles.
func (f mdsFleet) mdsSnapshot(ctx context.Context) ([]*MDS, error) {
	if f.core.Cluster() == nil {
		return nil, errNilCluster
	}
	if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
		return nil, err
	}
	defer servicehook.Unlock(f.core.Cluster())
	return f.mds.roster.snapshot(), nil
}

// scale is ScaleMDS for validated counts.
func (f mdsFleet) scale(ctx context.Context, active, standby int) (returnErr error) {
	if f.core.Cluster() == nil {
		return errNilCluster
	}
	c := f.core.Cluster()
	release, err := lockSetupThenTopology(ctx, c)
	if err != nil {
		return err
	}
	defer release()
	if *f.first == nil && f.mds.coldMDS != nil {
		servicehook.Unlock(c)
		return f.scaleColdMDS(ctx, active, standby, f.startMDS)
	}
	if err := f.checkScaleOwner(); err != nil {
		servicehook.Unlock(c)
		return err
	}
	desired := *f.config
	desired.ActiveMDS, desired.StandbyMDS = active, standby
	servicehook.Unlock(c)
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	status, err := f.checkScalable(ctx)
	if err != nil {
		return err
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	if err := f.checkScaleOwner(); err != nil {
		servicehook.Unlock(c)
		return err
	}
	*f.config = desired
	servicehook.Unlock(c)
	// A replay follower can replace only the rank it follows. Recycle followers
	// into ordinary standbys while growing ranks, then restore the preference.
	// The pause is recorded before its command, so that a lost reply restores
	// the preference too. A restore that fails is retried by the next scale.
	defer func() {
		if f.mds.replayPaused {
			returnErr = errors.Join(returnErr, f.restoreStandbyReplay(ctx))
		}
	}()
	if desired.StandbyReplay && active > status.MaxMDS {
		f.mds.replayPaused = true
		if _, err := c.Ceph(ctx, "fs", "set", f.core.Name(), "allow_standby_replay", "false"); err != nil {
			return fmt.Errorf("prepare replay followers for rank growth: %w", err)
		}
		if err := f.waitReplayFollowersStandby(ctx, status.MaxMDS); err != nil {
			return err
		}
	}
	if err := f.growMDSs(ctx, active+standby); err != nil {
		return err
	}
	if err := f.setMDSCounts(ctx, status.MaxMDS, active, standby); err != nil {
		return err
	}
	if err := f.retireSurplusMDSs(ctx, active, standby); err != nil {
		return err
	}
	if f.mds.replayPaused {
		if _, err := c.Ceph(ctx, "fs", "set", f.core.Name(), "allow_standby_replay", "true"); err != nil {
			return fmt.Errorf("restore cephfs standby replay: %w", err)
		}
		f.mds.replayPaused = false
	}
	return f.waitReady(ctx)
}

// checkScaleOwner refuses scaling a filesystem that is not an initialized,
// registered filesystem of a running cluster, or whose MDS replacement cohort
// is incomplete. Owner held: the caller holds the cluster mutex.
func (f mdsFleet) checkScaleOwner() error {
	if !f.core.Registered() || *f.first == nil || f.core.Native() == nil {
		return servicehook.Invalid(errors.New("cephfs must be an initialized filesystem owned by a running cluster"))
	}
	return f.completedMDSReplacementCohort()
}

// restoreStandbyReplay turns standby replay back on after a failed scale,
// with its own bound so that a cancelled scale still restores the preference.
func (f mdsFleet) restoreStandbyReplay(ctx context.Context) error {
	restoreCtx, restoreCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer restoreCancel()
	if _, err := f.core.Cluster().Ceph(restoreCtx, "fs", "set", f.core.Name(), "allow_standby_replay", "true"); err != nil {
		return fmt.Errorf("restore cephfs standby replay: %w", err)
	}
	f.mds.replayPaused = false
	return nil
}

// checkScalable is the preflight of ScaleMDS, run without the topology lock:
// the native pools still match, every owned MDS is active or a registered
// standby and every owned container is running. It returns the status the
// scale starts from.
func (f mdsFleet) checkScalable(ctx context.Context) (*FilesystemStatus, error) {
	if _, err := f.core.ReadNativePools(ctx); err != nil {
		return nil, err
	}
	status, err := f.status(ctx)
	if err != nil {
		return nil, err
	}
	daemons, err := f.mdsSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	if !cephFSMDSSettled(status, status.MaxMDS, len(daemons)) {
		return nil, servicehook.Invalid(errors.New("cephfs owned MDSs must be active or registered standbys before scaling"))
	}
	for _, daemon := range daemons {
		state, err := daemon.State(ctx)
		if err != nil {
			return nil, fmt.Errorf("inspect mds.%s before scaling: %w", daemon.ID, faulthook.ClassifyDocker(ctx, err))
		}
		if state == nil || !state.Running {
			return nil, servicehook.Invalid(fmt.Errorf("mds.%s is not running; restore it before scaling", daemon.ID))
		}
	}
	return status, nil
}

// waitReplayFollowersStandby waits, after standby replay was turned off,
// until every replay follower has become an ordinary standby, so that growing
// ranks can use them. ScaleMDS restores the preference.
func (f mdsFleet) waitReplayFollowersStandby(ctx context.Context, maxMDS int) error {
	if err := f.pollStatus(ctx, func(current *FilesystemStatus) error {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if len(current.StandbyReplay) != 0 || !cephFSMDSSettled(current, maxMDS, len(daemons)) {
			return fmt.Errorf("cephfs %q still has replay followers or unsettled MDSs: %s, owned MDSs=%d", f.core.Name(), describeMDSs(current), len(daemons))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("wait for replay followers to become standbys: %w", err)
	}
	return nil
}

// growMDSs starts owned MDSs until the filesystem owns want of them. Setup
// held: the caller holds setupMu, which startMDS requires.
func (f mdsFleet) growMDSs(ctx context.Context, want int) error {
	for {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if len(daemons) >= want {
			return nil
		}
		if err := f.startMDS(ctx); err != nil {
			return fmt.Errorf("add cephfs MDS while scaling: %w", err)
		}
	}
}

// setMDSCounts sets max_mds (when it changes) and standby_count_wanted, then
// waits for the rank handoff. A retiring rank passes through up:stopping
// before it respawns as standby. Active count alone would miss that
// transition; every owned daemon is accounted for before any surplus
// candidate is selected for retirement.
func (f mdsFleet) setMDSCounts(ctx context.Context, maxMDS, active, standby int) error {
	if maxMDS != active {
		if _, err := f.core.Cluster().Ceph(ctx, "fs", "set", f.core.Name(), "max_mds", strconv.Itoa(active), "--yes-i-really-mean-it"); err != nil {
			return fmt.Errorf("scale cephfs active ranks: %w", err)
		}
	}
	if _, err := f.core.Cluster().Ceph(ctx, "fs", "set", f.core.Name(), "standby_count_wanted", strconv.Itoa(standby)); err != nil {
		return fmt.Errorf("scale cephfs standby count: %w", err)
	}
	if err := f.pollStatus(ctx, func(status *FilesystemStatus) error {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if !cephFSMDSSettled(status, active, len(daemons)) {
			return fmt.Errorf("cephfs %q has not handed off its ranks: %s, owned MDSs=%d", f.core.Name(), describeMDSs(status), len(daemons))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("wait for cephfs rank handoff: %w", err)
	}
	return nil
}

// retireSurplusMDSs retires safely registered owned standbys until the
// filesystem owns active+standby MDSs. Setup held: the caller holds setupMu,
// which retireMDS requires.
func (f mdsFleet) retireSurplusMDSs(ctx context.Context, active, standby int) error {
	for {
		daemons, err := f.mdsSnapshot(ctx)
		if err != nil {
			return err
		}
		if len(daemons) <= active+standby {
			return nil
		}
		status, err := f.status(ctx)
		if err != nil {
			return err
		}
		candidate := cephFSMDSRetirementCandidate(status, daemons, active)
		if candidate == nil {
			return errors.New("no safely registered owned standby is available for cephfs scale-down")
		}
		if err := f.retireMDS(ctx, *candidate); err != nil {
			return err
		}
	}
}

func (f mdsFleet) startMDS(ctx context.Context) error {
	return f.startMDSWithService(ctx, f.startService)
}

// mdsStarter starts the named service container from an image.
type mdsStarter = func(context.Context, string, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)

// startService starts an MDS container that the cluster owns.
func (f mdsFleet) startService(ctx context.Context, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	return servicehook.StartService(ctx, f.core.Cluster(), name, image, opts...)
}

// The private service seam preserves real daemon/partial publication while
// allowing lifecycle units to avoid Docker. Production always uses startService.
func (f mdsFleet) startMDSWithService(ctx context.Context, start mdsStarter) error {
	_, err := f.startMDSWithAdmission(ctx, start, MDSOptions{}, nil, nil)
	return err
}

// mdsStartAdmission is what the admission phase of startMDSWithAdmission hands
// to the later phases: the reserved daemon name, the customizers read under the
// cluster mutex, whether this start consumed cold permission, and the control
// container selected for the auth command (cold and replacement starts only).
type mdsStartAdmission struct {
	id      string
	opts    []testcontainers.ContainerCustomizer
	cold    bool
	control testcontainers.Container
}

// startMDSWithAdmission starts one MDS with options. The admit hook belongs only
// to explicit replacement, and the published hook to replacement and AddMDS;
// ordinary and cold starts, through startMDSWithService, pass nil hooks.
// Admission and publication run under c.mu; auth and startService run unlocked.
//
// The function runs three phases: admitMDSStart (under c.mu, released before it
// returns), createMDSCredentials (unlocked) and publishStartedMDS (under c.mu).
// The service start between the last two is unlocked. The caller holds setupMu
// for all of it (see filesystemRegistry.setupMu).
func (f mdsFleet) startMDSWithAdmission(ctx context.Context, start mdsStarter, options MDSOptions, admit func(context.Context, string) (testcontainers.Container, error), published func(*MDS)) (*MDS, error) {
	a, err := f.admitMDSStart(ctx, admit)
	if err != nil {
		return nil, err
	}
	id, cold := a.id, a.cold
	keyring, err := f.createMDSCredentials(ctx, a, admit != nil)
	if err != nil {
		return nil, err
	}
	moduleOpts := f.daemonOptions(id, keyring)
	moduleOpts = append(moduleOpts, a.opts...)
	image := options.imageOr(f.clusterImage())
	moduleOpts = append(moduleOpts, options.settleImage(&image))
	ctr, err := start(ctx, "mds."+id, image, moduleOpts...)
	// Publish only a real handle: a starter may return a typed nil with its
	// error when no container was created.
	ctr = servicehook.DiagnosticHandle(ctr)
	daemon := f.publishStartedMDS(ctx, id, image, ctr, err, published)
	if cold && (err != nil || ctr == nil) {
		return nil, clusterutil.OperationError(ctx, "start initial MDS service", err)
	}
	if admit != nil && (err != nil || ctr == nil || ctx.Err() != nil) {
		return daemon, clusterutil.OperationError(ctx, "start replacement MDS service", err)
	}
	return daemon, err
}

// daemonOptions is the container recipe of the MDS id with its keyring.
func (f mdsFleet) daemonOptions(id string, keyring []byte) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEnv(map[string]string{"CEPH_MDS_ID": id, "CEPH_FILESYSTEM": f.core.Name()}),
		testcontainers.WithEntrypoint("/bin/sh", "/tc/mds.sh"), testcontainers.WithCmd(),
		testcontainers.WithFiles(servicehook.ScriptFile("mds"), clusterutil.TextFile("/etc/ceph/mds.keyring", keyring, 0o600)),
		clusterutil.WaitReady(servicehook.StartupTimeout(f.core.Cluster()), wait.ForExec([]string{"test", "-S", "/var/run/ceph/ceph-mds." + id + ".asok"})),
	}
}

// admitMDSStart is the admission phase: it takes the topology mutex, checks that
// the cluster is open and this handle is the registered filesystem, reads the
// next name and the customizers, runs the cold-start ownership and control
// checks and consumes cold permission, runs the replacement admission hook, and
// reserves the name index. The mutex is released on every return, before any
// auth command.
func (f mdsFleet) admitMDSStart(ctx context.Context, admit func(context.Context, string) (testcontainers.Container, error)) (*mdsStartAdmission, error) {
	c := f.core.Cluster()
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return nil, err
	}
	if !f.core.Registered() {
		servicehook.Unlock(c)
		return nil, servicehook.Invalid(errors.New("cephfs cluster is terminated or filesystem ownership changed"))
	}
	id := f.mds.roster.nextID(f.core.Name())
	opts := f.mds.roster.customizers()
	cold := f.mds.coldMDS != nil && !f.mds.coldMDS.attempted
	var control testcontainers.Container
	if cold {
		if f.core.Native() != f.mds.coldMDS.identity || *f.first != nil || f.mds.roster.count() != 0 || f.mds.roster.issued() != 0 {
			servicehook.Unlock(c)
			return nil, servicehook.Invalid(errors.New("original cold MDS ownership changed before startup"))
		}
		var err error
		control, err = c.ControlContainer(ctx)
		if err != nil || control == nil {
			servicehook.Unlock(c)
			return nil, clusterutil.OperationError(ctx, "select initial MDS auth control", err)
		}
		if err := f.checkColdSelectedControl(ctx, control); err != nil {
			servicehook.Unlock(c)
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			servicehook.Unlock(c)
			return nil, err
		}
		// All owner/control admission has succeeded. The next call attempts
		// owned native auth mutation; uncertainty cannot authorize another first.
		f.mds.coldMDS.attempted = true
	}
	if admit != nil {
		var err error
		control, err = admit(ctx, id)
		if err != nil || control == nil {
			servicehook.Unlock(c)
			return nil, clusterutil.OperationError(ctx, "admit replacement MDS startup", err)
		}
	}
	f.mds.roster.reserveIndex()
	servicehook.Unlock(c)
	return &mdsStartAdmission{id: id, opts: opts, cold: cold, control: control}, nil
}

// createMDSCredentials runs the auth command for the reserved daemon, without
// any lock. A cold or replacement start sends it through the control container
// selected during admission; an ordinary start uses the cluster CLI.
// The key is recorded before the command that creates it, so removal deletes
// it even when the reply is lost. A key that existed before belongs to the
// caller: the daemon uses it, but it is not recorded and never deleted. Cold
// and replacement starts refused such a key during admission.
func (f mdsFleet) createMDSCredentials(ctx context.Context, a *mdsStartAdmission, replacement bool) ([]byte, error) {
	args := []string{"auth", "get-or-create", "mds." + a.id,
		"mon", "allow profile mds", "mgr", "allow profile mds",
		"osd", "allow rw tag cephfs *=*", "mds", "allow"}
	if a.cold || replacement {
		f.recordMDSCredentials(a.id)
		keyring, err := servicehook.Command(ctx, a.control, controlCeph(args...)...)
		if err != nil {
			if replacement {
				return nil, clusterutil.OperationError(ctx, "create replacement MDS credentials", err)
			}
			return nil, clusterutil.OperationError(ctx, "create initial MDS credentials", err)
		}
		return keyring, nil
	}
	data, err := servicehook.AuthCommand(ctx, f.core.Cluster(), "inspect the MDS identities", "auth", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	exists, err := mdsmap.IdentityPresent(data, "mds."+a.id)
	if err != nil {
		return nil, fmt.Errorf("inspect mds.%s credentials: %w", a.id, err)
	}
	if !exists {
		f.recordMDSCredentials(a.id)
	}
	keyring, err := f.core.Cluster().Ceph(ctx, args...)
	if err != nil {
		return nil, fmt.Errorf("create mds.%s credentials: %w", a.id, err)
	}
	return keyring, nil
}

// recordMDSCredentials records a key that this fleet is about to create, even
// when the command's reply is lost or the service starter never returns a
// container handle.
func (f mdsFleet) recordMDSCredentials(id string) {
	c := f.core.Cluster()
	servicehook.Lock(c)
	if f.mds.credentials == nil {
		f.mds.credentials = make(map[string]bool)
	}
	f.mds.credentials[id] = true
	servicehook.Unlock(c)
}

// publishStartedMDS is the publication phase: for a real handle (nil means the
// starter created no container) it takes the cluster mutex, records the daemon
// with its creation identity in the roster, sets the embedded Container if it
// was unset, runs the published hook and releases. It returns the published
// daemon, or nil when there was no handle. A start error does not stop
// publication: partial handles stay owned.
func (f mdsFleet) publishStartedMDS(ctx context.Context, id, image string, ctr testcontainers.Container, startErr error, published func(*MDS)) *MDS {
	if ctr == nil {
		return nil
	}
	c := f.core.Cluster()
	servicehook.Lock(c)
	daemon := &MDS{Container: ctr, DaemonName: id, ID: id, FilesystemName: f.core.Name()}
	// A failed or canceled identity capture never loses the cleanup handle or
	// changes the original starter's error.
	daemon.identity = &cephFSMDSIdentity{fleet: f, native: f.core.Native(), descriptor: daemon, container: ctr, name: id, image: image, cid: ctr.GetContainerID()}
	if startErr == nil && daemon.identity.native != nil && cephFSMDSFullCID(daemon.identity.cid) {
		fsid, confirmed, err := servicehook.ClusterIdentity(ctx, c)
		if err == nil && confirmed && ctx.Err() == nil {
			daemon.identity.fsid, daemon.identity.confirmed = fsid, true
		}
	}
	f.mds.roster.publish(daemon)
	if *f.first == nil {
		*f.first = ctr
	}
	if published != nil {
		published(daemon)
	}
	servicehook.Unlock(c)
	return daemon
}

func (f mdsFleet) retireMDS(ctx context.Context, candidate MDSDaemonStatus) error {
	c := f.core.Cluster()
	var daemon *MDS
	daemons, err := f.mdsSnapshot(ctx)
	if err != nil {
		return err
	}
	for _, owned := range daemons {
		if owned.ID == candidate.Name {
			daemon = owned
			break
		}
	}
	if daemon == nil || !candidate.Owned || candidate.GID == 0 || (candidate.State != "up:standby" && candidate.State != "up:standby-replay") {
		return servicehook.Invalid(errors.New("refuse to retire an unowned or non-standby MDS"))
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	err = servicehook.FenceNative(ctx, c, daemon.GetContainerID())
	servicehook.Unlock(c)
	if err != nil {
		return fmt.Errorf("fence surplus mds.%s: %w", daemon.ID, err)
	}
	grace := 5 * time.Second
	if err := daemon.Stop(ctx, &grace); err != nil {
		return fmt.Errorf("stop surplus mds.%s: %w", daemon.ID, servicehook.ClassifyExec(ctx, err))
	}
	if _, err := c.Ceph(ctx, "mds", "fail", strconv.FormatUint(candidate.GID, 10)); err != nil {
		return fmt.Errorf("remove surplus mds.%s generation %d: %w", daemon.ID, candidate.GID, err)
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		data, err := c.Ceph(ctx, "fs", "dump", "--format", "json")
		if err != nil {
			return false, err
		}
		absent, err := cephFSMDSAbsent(data, candidate.Name, candidate.GID)
		if err == nil && !absent {
			err = fmt.Errorf("mds.%s generation %d is still in the FSMap", candidate.Name, candidate.GID)
		}
		return absent, err
	}); err != nil {
		return fmt.Errorf("wait for surplus mds.%s to leave FSMap: %w", daemon.ID, err)
	}
	if err := daemon.Terminate(ctx); !servicehook.OnlyMissingHostResource(err) {
		return fmt.Errorf("terminate surplus mds.%s: %w", daemon.ID, servicehook.ClassifyExec(ctx, err))
	}
	servicehook.Lock(c)
	f.unpublishMDS(daemon)
	created := f.mds.credentials[daemon.ID]
	servicehook.Unlock(c)
	if !created {
		return nil
	}
	if err := deleteMDSKey(ctx, c, daemon.ID); err != nil {
		return fmt.Errorf("remove surplus mds.%s credentials: %w", daemon.ID, err)
	}
	servicehook.Lock(c)
	delete(f.mds.credentials, daemon.ID)
	servicehook.Unlock(c)
	return nil
}

func cephFSMDSSettled(status *FilesystemStatus, active, owned int) bool {
	if status == nil || active < 1 || status.MaxMDS != active || len(status.Active) != active || len(status.Active)+len(status.Standby)+len(status.StandbyReplay) != owned {
		return false
	}
	return ownedActiveRanks(status.Active)
}

// ownedActiveRanks reports whether active holds ranks 0, 1, ... in order,
// each by an owned daemon with a GID.
func ownedActiveRanks(active []MDSDaemonStatus) bool {
	for rank, daemon := range active {
		if daemon.Rank != rank || !daemon.Owned || daemon.GID == 0 {
			return false
		}
	}
	return true
}

func cephFSMDSRetirementCandidate(status *FilesystemStatus, daemons []*MDS, active int) *MDSDaemonStatus {
	if !cephFSMDSSettled(status, active, len(daemons)) {
		return nil
	}
	for _, candidates := range [][]MDSDaemonStatus{status.Standby, status.StandbyReplay} {
		for i := len(daemons) - 1; i >= 0; i-- {
			for _, candidate := range candidates {
				if candidate.Name == daemons[i].ID && candidate.Owned && candidate.GID != 0 {
					return &candidate
				}
			}
		}
	}
	return nil
}

func cephFSMDSAbsent(data []byte, name string, gid uint64) (bool, error) {
	fsmap, err := fsbase.DecodeFSMap(data)
	if err != nil {
		return false, fmt.Errorf("decode FSMap while retiring MDS: %w", err)
	}
	return !fsmap.HasDaemon(name, gid), nil
}

// status is MDSStatus.
func (f mdsFleet) status(ctx context.Context) (*FilesystemStatus, error) {
	sample, _, err := f.readMDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	return &sample.status, nil
}

// readMDSStatus is one status read: the owner sample, refused before any
// native command when it already refuses the filesystem, then one FSMap,
// resolved against the creation identity. It returns the decoded FSMap too.
func (f mdsFleet) readMDSStatus(ctx context.Context) (mdsSample, fsbase.FSMap, error) {
	if f.core.Cluster() == nil {
		return mdsSample{}, fsbase.FSMap{}, errNilCluster
	}
	owner, err := f.ownerSample(ctx)
	if err != nil {
		return mdsSample{}, fsbase.FSMap{}, fmt.Errorf("snapshot owned CephFS MDSs: %w", err)
	}
	if err := checkMDSOwner(f.core.Name(), owner); err != nil {
		return mdsSample{}, fsbase.FSMap{}, err
	}
	data, err := f.readFSMap(ctx)
	if err != nil {
		return mdsSample{}, fsbase.FSMap{}, fmt.Errorf("read cephfs MDS status: %w", err)
	}
	return resolveMDSStatus(f.core.Name(), owner, data)
}

// checkMDSOwner refuses an owner sample that no FSMap can make readable: a
// terminated cluster, a filesystem that is no longer registered and one
// without a native identity, each as ceph.ErrInvalidRequest.
func checkMDSOwner(name string, owner mdsOwnerSample) error {
	switch {
	case !owner.open:
		return servicehook.Invalid(errors.New("the cluster is terminated"))
	case !owner.registered:
		return servicehook.Invalid(fmt.Errorf("cephfs %q was removed or this handle no longer owns it", name))
	case owner.native == nil:
		return servicehook.Invalid(fmt.Errorf("cephfs %q has no confirmed creation identity", name))
	}
	return nil
}

// resolveMDSStatus checks one read against the filesystem's creation
// identity and decodes it, returning the status sample and the FSMap. A
// refused owner state, a filesystem absent from a complete FSMap and an
// identity change are ceph.ErrInvalidRequest: a later read cannot undo them.
// A decode failure or an incomplete FSMap is a plain error.
func resolveMDSStatus(name string, owner mdsOwnerSample, data []byte) (mdsSample, fsbase.FSMap, error) {
	if err := checkMDSOwner(name, owner); err != nil {
		return mdsSample{}, fsbase.FSMap{}, err
	}
	native := owner.native
	topology, err := decodeCephFSMDSTopology(data, name, owner.daemons)
	if errors.Is(err, errFilesystemAbsent) {
		if err := checkWatchedFSMap(data, name); err != nil {
			return mdsSample{}, fsbase.FSMap{}, err
		}
		return mdsSample{}, fsbase.FSMap{}, servicehook.Invalid(fmt.Errorf("cephfs %q (FSMap ID %d) is absent from the FSMap: the filesystem was removed", name, native.ID))
	}
	if err != nil {
		return mdsSample{}, fsbase.FSMap{}, err
	}
	if topology.status.FilesystemID != native.ID || topology.metadataPool != native.MetadataPool || topology.defaultPool != native.DefaultPool {
		if err := checkWatchedFSMap(data, name); err != nil {
			return mdsSample{}, fsbase.FSMap{}, err
		}
		return mdsSample{}, fsbase.FSMap{}, servicehook.Invalid(fmt.Errorf("cephfs %q now has FSMap ID %d with metadata pool %d and default data pool %d instead of %d, %d and %d: recreated under the same name",
			name, topology.status.FilesystemID, topology.metadataPool, topology.defaultPool, native.ID, native.MetadataPool, native.DefaultPool))
	}
	return mdsSample{epoch: topology.epoch, mdsMapEpoch: topology.mdsMapEpoch, status: *topology.status}, topology.fsmap, nil
}

// mdsOwnerSample is the owner side of one MDS status read, captured in one
// topology lock section before the FSMap is read: the owned daemons in
// creation order, whether the cluster is open and still registers this
// filesystem, and the native identity captured at creation (nil before it is
// captured).
type mdsOwnerSample struct {
	daemons          []*MDS
	open, registered bool
	native           *fsbase.NativeIdentity
}

// ownerSample takes the topology lock through ctx, captures the owner side of
// a status read and releases the lock before it returns. native is a copy
// without the pool attachments.
func (f mdsFleet) ownerSample(ctx context.Context) (mdsOwnerSample, error) {
	c := f.core.Cluster()
	if c == nil {
		return mdsOwnerSample{}, errNilCluster
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return mdsOwnerSample{}, err
	}
	defer servicehook.Unlock(c)
	sample := mdsOwnerSample{daemons: f.mds.roster.snapshot(), open: !servicehook.Closed(c), registered: f.core.Registered()}
	if native := f.core.Native(); native != nil {
		sample.native = &fsbase.NativeIdentity{ID: native.ID, MetadataPool: native.MetadataPool, DefaultPool: native.DefaultPool}
	}
	return sample, nil
}

// readFSMap reads the native FSMap without any fixture lock.
func (f mdsFleet) readFSMap(ctx context.Context) ([]byte, error) {
	return f.core.Cluster().Ceph(ctx, "fs", "dump", "--format", "json")
}

// pollStatus reads the MDS status until settled returns nil or ctx ends. The
// error that settled returns says what the wait last saw. A refused read ends
// the wait at once, because a later read cannot undo a removed or recreated
// filesystem or a terminated cluster. Every other failure is retried.
func (f mdsFleet) pollStatus(ctx context.Context, settled func(*FilesystemStatus) error) error {
	var refused error
	err := clusterutil.Poll(ctx, func() (bool, error) {
		status, err := f.status(ctx)
		if errors.Is(err, ceph.ErrInvalidRequest) {
			refused = err
			return true, nil
		}
		if err == nil {
			err = settled(status)
		}
		return err == nil, err
	})
	if refused != nil {
		return refused
	}
	return err
}

// describeMDSs is what a wait reports about the daemons that it last saw.
func describeMDSs(status *FilesystemStatus) string {
	return fmt.Sprintf("active=%v standby=%v replay=%v max_mds=%d", status.Active, status.Standby, status.StandbyReplay, status.MaxMDS)
}

// waitReady is WaitReady.
func (f mdsFleet) waitReady(ctx context.Context) error {
	if f.core.Cluster() == nil {
		return errNilCluster
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(f.core.Cluster()))
	defer cancel()
	if err := f.pollStatus(ctx, func(status *FilesystemStatus) error {
		if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
			return err
		}
		config := *f.config
		servicehook.Unlock(f.core.Cluster())
		if !cephFSMDSReady(status, config) {
			return fmt.Errorf("cephfs %q is not ready: %s", f.core.Name(), describeMDSs(status))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("wait for cephfs MDS topology: %w", err)
	}
	return nil
}

func cephFSMDSReady(status *FilesystemStatus, config Config) bool {
	if status.MaxMDS != config.ActiveMDS || len(status.Active) != config.ActiveMDS || len(status.Standby)+len(status.StandbyReplay) != config.StandbyMDS || !ownedActiveRanks(status.Active) {
		return false
	}
	wantedReplay := 0
	if config.StandbyReplay {
		wantedReplay = min(config.ActiveMDS, config.StandbyMDS)
	}
	seenRanks := make(map[int]bool, len(status.StandbyReplay))
	for _, daemon := range status.StandbyReplay {
		if !daemon.Owned || daemon.GID == 0 || daemon.Rank < 0 || daemon.Rank >= config.ActiveMDS || seenRanks[daemon.Rank] {
			return false
		}
		seenRanks[daemon.Rank] = true
	}
	return len(status.StandbyReplay) == wantedReplay
}

// mdsStatus is the public status of one decoded FSMap daemon entry.
func mdsStatus(info fsbase.MDSInfo) MDSDaemonStatus {
	return MDSDaemonStatus{Name: info.Name, Rank: info.Rank, GID: info.GID, State: info.State, Owned: info.Owned}
}

// errFilesystemAbsent is the decode error of an FSMap that does not hold the
// named filesystem.
var errFilesystemAbsent = errors.New("is absent from FSMap")

// mdsTopology is the MDS status of one filesystem together with the native
// evidence of the same FSMap: the FSMap and MDSMap epochs and the
// filesystem's metadata and default data pool IDs (-1 when the map lists no
// data pool).
type mdsTopology struct {
	epoch, mdsMapEpoch        uint64
	metadataPool, defaultPool int64
	status                    *FilesystemStatus
	fsmap                     fsbase.FSMap
}

// decodeCephFSMDSTopology decodes one FSMap into the named filesystem's MDS
// status, with daemons as the owned roster. An FSMap without the filesystem
// is errFilesystemAbsent.
func decodeCephFSMDSTopology(data []byte, name string, daemons []*MDS) (mdsTopology, error) {
	fsmap, err := fsbase.DecodeFSMap(data)
	if err != nil {
		return mdsTopology{}, fmt.Errorf("decode cephfs MDS status: %w", err)
	}
	for _, filesystem := range fsmap.Filesystems {
		if filesystem.MDSMap.Name == name && filesystem.MDSMap.Info == nil {
			return mdsTopology{}, fmt.Errorf("decode cephfs FSMap: mds info of cephfs %q is missing", name)
		}
	}
	owned := make(map[string]bool, len(daemons))
	for _, daemon := range daemons {
		if daemon != nil && daemon.FilesystemName == name {
			owned[daemon.ID] = true
		}
	}
	for _, filesystem := range fsmap.Filesystems {
		if filesystem.MDSMap.Name != name {
			continue
		}
		status := &FilesystemStatus{FilesystemName: name, FilesystemID: filesystem.ID, MaxMDS: filesystem.MDSMap.MaxMDS}
		for _, info := range filesystem.MDSMap.Info {
			info.Owned = owned[info.Name]
			switch info.State {
			case "up:active":
				status.Active = append(status.Active, mdsStatus(info))
			case "up:standby-replay":
				if info.Owned && info.JoinFSCID == filesystem.ID {
					status.StandbyReplay = append(status.StandbyReplay, mdsStatus(info))
				}
			}
		}
		for _, info := range fsmap.Standbys {
			if owned[info.Name] && info.State == "up:standby" && info.JoinFSCID == filesystem.ID {
				info.Owned = true
				status.Standby = append(status.Standby, mdsStatus(info))
			}
		}
		less := func(a, b MDSDaemonStatus) int {
			if a.Rank != b.Rank {
				return cmp.Compare(a.Rank, b.Rank)
			}
			return cmp.Compare(a.Name, b.Name)
		}
		slices.SortFunc(status.Active, less)
		slices.SortFunc(status.Standby, less)
		slices.SortFunc(status.StandbyReplay, less)
		topology := mdsTopology{epoch: fsmap.Epoch, mdsMapEpoch: filesystem.MDSMap.Epoch,
			metadataPool: filesystem.MDSMap.MetadataPool, defaultPool: -1, status: status, fsmap: fsmap}
		if len(filesystem.MDSMap.DataPools) > 0 {
			topology.defaultPool = filesystem.MDSMap.DataPools[0]
		}
		return topology, nil
	}
	return mdsTopology{}, fmt.Errorf("cephfs filesystem %q %w", name, errFilesystemAbsent)
}

func validatePoolPlacement(ctx context.Context, c *ceph.Container, config Config) error {
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	defer servicehook.Unlock(c)
	if servicehook.Closed(c) {
		return servicehook.Invalid(errors.New("ceph cluster is terminated"))
	}
	if c.Container == nil {
		return servicehook.Invalid(errors.New("ceph control container is unavailable"))
	}
	for _, pool := range cephFSConfiguredPools(config) {
		count := servicehook.PoolPlacementDomains(c, pool)
		needed := pool.Replicas
		if ec := pool.ErasureCode; ec != nil {
			needed = ec.K + ec.M
		}
		if count < needed {
			return servicehook.Invalid(fmt.Errorf("cephfs pool %q needs %d distinct %s domains in root %q with device class %q; cluster owns %d", pool.Name, needed, pool.FailureDomain, pool.CRUSHRoot, pool.DeviceClass, count))
		}
	}
	return nil
}

func cephFSConfiguredPools(config Config) []ceph.PoolConfig {
	return append([]ceph.PoolConfig{config.MetadataPool, config.DataPool}, config.AdditionalDataPools...)
}

func normalizeCephFSConfig(config Config) (Config, error) {
	if config.Name == "" {
		config.Name = "tc-cephfs"
	}
	// A generated pool name adds up to 9 characters ("-metadata") and may have
	// at most 128, so a name of 110 characters leaves room for every suffix.
	if (config.Name[0] >= '0' && config.Name[0] <= '9') || len(config.Name) > 110 || !naming.PoolResource.MatchString(config.Name) {
		return config, servicehook.Invalid(errors.New("filesystem name must use letters, digits, underscores, dots or dashes, start with a letter or underscore, and fit generated pool names"))
	}
	if config.NoInitialMDS && (config.ActiveMDS != 0 || config.StandbyMDS != 0 || config.StandbyReplay) {
		return config, servicehook.Invalid(errors.New("NoInitialMDS requires omitted active/standby counts and no standby replay"))
	}
	if config.ActiveMDS == 0 {
		config.ActiveMDS = 1
	}
	if err := validateMDSCounts(config.ActiveMDS, config.StandbyMDS); err != nil {
		return config, err
	}
	if config.StandbyReplay && config.StandbyMDS == 0 {
		return config, servicehook.Invalid(errors.New("standby replay requires at least one standby MDS"))
	}
	if config.MetadataPool.Name == "" {
		config.MetadataPool.Name = config.Name + "-metadata"
	}
	if config.DataPool.Name == "" {
		config.DataPool.Name = config.Name + "-data"
	}
	if config.MetadataPool.ErasureCode != nil || config.DataPool.ErasureCode != nil {
		return config, servicehook.Invalid(errors.New("CephFS metadata and default data pools must be replicated; use additional pools for erasure-coded file data"))
	}
	config.AdditionalDataPools = slices.Clone(config.AdditionalDataPools)
	pools := []*ceph.PoolConfig{&config.MetadataPool, &config.DataPool}
	for i := range config.AdditionalDataPools {
		pools = append(pools, &config.AdditionalDataPools[i])
	}
	names := make(map[string]bool, len(pools))
	for _, pool := range pools {
		if pool.Application != "" && pool.Application != "cephfs" {
			return config, servicehook.Invalid(fmt.Errorf("CephFS pool %q must use application cephfs", pool.Name))
		}
		pool.Application = "cephfs"
		resolved, err := servicehook.NormalizePool(*pool)
		if err != nil {
			return config, fmt.Errorf("configure CephFS pool %q: %w", pool.Name, err)
		}
		*pool = resolved
		if names[pool.Name] {
			return config, servicehook.Invalid(fmt.Errorf("CephFS pool name %q is duplicated", pool.Name))
		}
		names[pool.Name] = true
	}
	return config, nil
}

func validateMDSCounts(active, standby int) error {
	// Ceph's MAX_MDS is 0x100; standby_count_wanted is a signed 32-bit field.
	if active < 1 || active > 256 || standby < 0 || uint64(standby) > 1<<31-1 || active > int(^uint(0)>>1)-standby {
		return servicehook.Invalid(errors.New("active MDS count must be 1..256 and standby count 0..2147483647 without overflowing their total"))
	}
	return nil
}

func cephFSMDSID(name string, index int) string {
	if name == "tc-cephfs" && index == 0 {
		return "a"
	}
	return name + "-" + strconv.Itoa(index)
}
