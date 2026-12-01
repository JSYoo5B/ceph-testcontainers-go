package rbd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdcache"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// Defaults of ImmutableObjectCache.
const (
	DefaultImmutableObjectCachePath    = rbdcache.DefaultPath
	DefaultImmutableObjectCacheSocket  = rbdcache.DefaultSocket
	DefaultImmutableObjectCacheMaxSize = 1 << 30
)

// ImmutableObjectCache configures the RBD immutable object cache daemon,
// ceph-immutable-object-cache, that StartImmutableObjectCache starts in a
// client container. The daemon caches whole parent-image objects of clones
// for the librbd clients in that container that enable the parent cache.
type ImmutableObjectCache struct {
	// ID is the cephx ID, client.<ID>, that the daemon uses to read the
	// parent objects; empty means admin. The container's ceph.conf must name
	// its keyring, as ceph.ClientConfig.WithIdentity does.
	ID string
	// Path is the cache directory; empty means
	// DefaultImmutableObjectCachePath. It must be absent or empty. The lease
	// stores the daemon's objects in a private subdirectory of Path.
	Path string
	// Socket is the path of the daemon's client socket; empty means
	// DefaultImmutableObjectCacheSocket. It must not exist, and it must not
	// be under Path. The librbd client socket path is limited to 107 bytes.
	Socket string
	// MaxSize is immutable_object_cache_max_size in bytes; 0 means
	// DefaultImmutableObjectCacheMaxSize. The daemon treats it as a target,
	// not a hard limit.
	MaxSize int64
}

// ImmutableObjectCacheStatus is what the client container reports for the
// daemon and its cache directory.
type ImmutableObjectCacheStatus struct {
	// Running means that the daemon the lease started still runs.
	Running bool
	// PID is the owned daemon's observed process ID in the client container,
	// including after an unconfirmed start. It is zero when Running is false.
	PID int
	// CachedObjects and CachedBytes count the daemon's object files and
	// their bytes. Lease ownership records are excluded.
	CachedObjects int
	CachedBytes   int64
	// RADOSReads is the daemon's objecter read count while Running: the
	// parent objects it read from RADOS to cache them. The daemon has no
	// cache hit counters of its own.
	RADOSReads uint64
}

// ImmutableObjectCacheLease owns one daemon that StartImmutableObjectCache
// started, with its socket and cache directory. It signals the process only
// while its command line holds both the lease's unique PID file and its
// private listening socket, so a reused PID is never stopped. Librbd reaches
// that socket at the configured path through a hard link. Status.RADOSReads
// measures the daemon's reads from RADOS.
type ImmutableObjectCacheLease struct {
	// config is the request with its defaults filled in, fixed at the start:
	// Status, Stop, Restore and ClientOptions act on its path and socket.
	config ImmutableObjectCache

	mu          sync.Mutex
	client      testcontainers.Container
	adminSocket string
	pidFile     string
	pid         int
	createdPath bool // the cache directory did not exist before startup
	launchSent  bool // start was submitted after successful reservation
	// A pending reservation must be canceled before its directory is removed.
	reserveMarker        string
	cleanupMarker        string
	reservations         []string
	owner                string
	resourcesRemoved     bool
	controlsReleased     bool
	uncertainReservation string
	claim                string
	complete             bool
}

const immutableCacheReserveLabel = "reserve the immutable object cache lease"
const immutableCacheRollbackTimeout = 30 * time.Second

var immutableObjectCacheID = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// immutableObjectCacheScript is rbdcache.Script.
const immutableObjectCacheScript = rbdcache.Script

// StartImmutableObjectCache starts the RBD immutable object cache daemon
// in client, a container that the caller owns, and returns its lease. A
// librbd client in the same container uses the cache when it sets the
// lease's ClientOptions; other clients read the parents from RADOS. The
// container needs util-linux flock, ceph-immutable-object-cache, the librbd
// parent_cache plugin and python3 with access to libc's renameat2 syscall. A missing prerequisite is ceph.ErrImageCapability.
// Startup probes both reservation filesystems. A filesystem that cannot perform an
// atomic no-replace rename returns ceph.ErrEnvironmentUnavailable. Other
// rename failures report the affected directory and the Linux errno. A helper
// that exits without reporting a syscall result is identified by its exit status.
// An existing socket, a non-empty cache directory or an invalid path is
// refused with ceph.ErrInvalidRequest. Contention for the cache path or the
// public socket during startup also returns ceph.ErrInvalidRequest; if rollback
// fails the caller receives the lease for a later Restore. A daemon that
// exits or never opens its socket fails the call with ceph.ErrNativeFailure,
// and startup attempts to restore the prior state. A lost start reply or a
// failed cleanup returns a non-nil lease with the error. Automatic rollback
// uses a 30-second budget subject to an earlier caller deadline; its
// supervisor bounds any subsequent cancellation handshake. Keep that lease and
// call Restore with a fresh bounded context; a cleanup error needs attention.
//
//purpose:construction,condition
func StartImmutableObjectCache(ctx context.Context, client testcontainers.Container, config ImmutableObjectCache) (*ImmutableObjectCacheLease, error) {
	config, err := normalizeImmutableObjectCache(client, config)
	if err != nil {
		return nil, err
	}
	state, err := inspectImmutableObjectCache(ctx, client, config)
	if err != nil {
		return nil, fmt.Errorf("inspect the immutable object cache container: %w", err)
	}
	if err := immutableObjectCacheRefusal(state, config); err != nil {
		return nil, err
	}
	token := uuid.NewString()
	lease := &ImmutableObjectCacheLease{
		owner:       uuid.NewString(),
		config:      config,
		client:      client,
		adminSocket: path.Join(path.Dir(config.Socket), "immutable-object-cache-"+token[:8]+".asok"),
		pidFile:     rbdcache.PIDFile(config.Socket, token),
		createdPath: state.path == "none",
	}
	lease.claim = state.claim
	claimReport, err := runImmutableCacheCommand(ctx, client, immutableCacheReserveLabel, 0, 0, "sh", "-c", immutableObjectCacheScript, lease.owner, "claim", lease.claim, lease.pidFile+".lease")
	if err != nil {
		lease.reserveMarker, _ = supervised.Unconfirmed(err)
		return lease, fmt.Errorf("claim immutable object cache path: %w", err)
	}
	if claimReport.TimedOut {
		return lease.rollbackStart(ctx, errors.New("immutable object cache path claim timed out"))
	}
	if claimReport.ExitCode != 0 {
		out, inspectErr := immutableObjectCacheOp(ctx, client, lease.owner, "claim-held", lease.claim)
		if inspectErr != nil {
			return nil, inspectErr
		}
		held, inspectErr := parseImmutableObjectCacheFlag(out, "held")
		if inspectErr != nil {
			return nil, inspectErr
		}
		if held || claimReport.ExitCode == 3 {
			return nil, immutableCacheConflict()
		}
		return nil, fmt.Errorf("claim immutable object cache path: exit %d", claimReport.ExitCode)
	}
	directories := rbdcache.Reservations(lease.pidFile, lease.stageDirectory())
	for i, directory := range directories {
		var parentIdentity string
		if i == 1 && !lease.createdPath {
			parentIdentity = state.identity
		}
		report, err := runImmutableCacheCommand(ctx, client, immutableCacheReserveLabel, 0, 0, "sh", "-c", immutableObjectCacheScript, lease.owner, "reserve", directory, parentIdentity)
		if err == nil && !report.TimedOut && report.ExitCode != 0 {
			failure := fmt.Errorf("%s: exit %d", immutableCacheReserveLabel, report.ExitCode)
			if report.ExitCode == 3 {
				failure = immutableCacheConflict()
			} else {
				lease.reservations = append(lease.reservations, directory)
				lease.uncertainReservation = directory
				if report.ExitCode == 4 || report.ExitCode == 5 || report.ExitCode == 6 {
					failure = cacheRenameProbeError(directory, report)
				}
			}
			return lease.rollbackStart(ctx, failure)
		}
		lease.reservations = append(lease.reservations, directory)
		if err != nil || report.TimedOut {
			lease.uncertainReservation = directory
		}
		if err != nil {
			lease.reserveMarker, _ = supervised.Unconfirmed(err)
			return lease, fmt.Errorf("%s: %w", immutableCacheReserveLabel, err)
		}
		if report.TimedOut {
			return lease.rollbackStart(ctx, errors.New("immutable object cache lease reservation timed out"))
		}
		out, verifyErr := immutableObjectCacheOp(ctx, client, lease.owner, "confirm-reservation", directory)
		if verifyErr != nil {
			return lease.rollbackStart(ctx, verifyErr)
		}
		reserved, verifyErr := parseImmutableObjectCacheFlag(out, "reserved")
		if verifyErr != nil {
			return lease.rollbackStart(ctx, verifyErr)
		}
		if !reserved {
			failure := immutableCacheConflict()
			return lease.rollbackStart(ctx, failure)
		}
	}
	lease.launchSent = true
	started, err := lease.start(ctx, state)
	if err != nil {
		failure := fmt.Errorf("start the immutable object cache: %w", err)
		var native *ceph.NativeFailure
		if errors.As(err, &native) || started.replied {
			return lease.rollbackStart(ctx, failure)
		}
		// The caller retains the lease after a transport failure with no
		// terminal reply; Restore can fence even a delayed dispatch.
		return lease, failure
	}
	lease.pid = started.pid
	if started.ready {
		return lease, nil
	}
	cause := errors.New("the daemon did not open its socket")
	if started.exit != 0 {
		cause = fmt.Errorf("the daemon exited with status %d", started.exit)
	}
	var failure error = &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: "start the immutable object cache", Err: cause}
	if started.conflict {
		failure = immutableCacheConflict()
	}
	return lease.rollbackStart(ctx, failure)
}

// immutableObjectCacheRefusal maps the inspected client state to the refusal
// of StartImmutableObjectCache, or nil when startup may claim the path: a
// missing prerequisite is ceph.ErrImageCapability, an existing socket, a
// path that is not an absent or empty directory, a claimed path and an
// ancestor that is not a directory are ceph.ErrInvalidRequest.
func immutableObjectCacheRefusal(state immutableObjectCacheInspection, config ImmutableObjectCache) error {
	switch {
	case !state.rename:
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Capability: "renameat2", Err: errors.New("the immutable cache requires python3 with ctypes and libc renameat2")}
	case !state.flock:
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Capability: "flock", Err: errors.New("the immutable cache requires util-linux flock")}
	case !state.binary:
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Capability: "ceph-immutable-object-cache",
			Err: errors.New("the client container has no ceph-immutable-object-cache executable")}
	case !state.plugin:
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Capability: "librbd parent_cache plugin",
			Err: errors.New("the client container has no librbd parent_cache plugin")}
	case state.socket || state.invalidSocketParent:
		err := fmt.Errorf("the immutable object cache socket %s already exists", config.Socket)
		if state.invalidSocketParent {
			err = fmt.Errorf("an ancestor of the immutable object cache socket %s is not a directory", config.Socket)
		}
		return servicehook.Invalid(err)
	case state.path != "none" && state.path != "empty":
		err := fmt.Errorf("the immutable object cache path %s is not an absent or empty directory", config.Path)
		if state.path == "claimed" {
			err = fmt.Errorf("the immutable object cache path %s already has a lease claim at %s", config.Path, state.claim)
		}
		if state.path == "invalid-parent" {
			err = fmt.Errorf("an ancestor of the immutable object cache path %s is not a directory", config.Path)
		}
		return servicehook.Invalid(err)
	}
	return nil
}

func (l *ImmutableObjectCacheLease) rollbackStart(ctx context.Context, cause error) (*ImmutableObjectCacheLease, error) {
	deadline := time.Now().Add(immutableCacheRollbackTimeout)
	if caller, ok := ctx.Deadline(); ok && caller.Before(deadline) {
		deadline = caller
	}
	rollback, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	if err := l.restore(rollback); err != nil {
		return l, errors.Join(cause, err)
	}
	return nil, cause
}

// cacheRenameProbeError is rbdcache.RenameProbeError.
func cacheRenameProbeError(directory string, report supervised.Report) error {
	return rbdcache.RenameProbeError(directory, report)
}

func immutableCacheConflict() error {
	return servicehook.Invalid(errors.New("immutable object cache path or socket is already claimed or changed during startup"))
}

func normalizeImmutableObjectCache(client testcontainers.Container, config ImmutableObjectCache) (ImmutableObjectCache, error) {
	if client == nil {
		return config, servicehook.Invalid(errors.New("the immutable object cache requires a client container"))
	}
	if config.ID == "" {
		config.ID = "admin"
	}
	if config.Path == "" {
		config.Path = DefaultImmutableObjectCachePath
	}
	if config.Socket == "" {
		config.Socket = DefaultImmutableObjectCacheSocket
	}
	if config.MaxSize == 0 {
		config.MaxSize = DefaultImmutableObjectCacheMaxSize
	}
	switch {
	case !immutableObjectCacheID.MatchString(config.ID) || strings.HasPrefix(config.ID, "-"):
		return config, servicehook.Invalid(fmt.Errorf("invalid cephx ID %q", config.ID))
	case !cleanAbsolute(config.Path) || config.Path == "/":
		return config, servicehook.Invalid(fmt.Errorf("the cache path %q is not a clean absolute path below /", config.Path))
	case !cleanAbsolute(config.Socket) || config.Socket == "/":
		return config, servicehook.Invalid(fmt.Errorf("the socket %q is not a clean absolute path below /", config.Socket))
	case len(config.Socket) > 107:
		return config, servicehook.Invalid(errors.New("the cache socket path exceeds the 107-byte librbd client socket limit"))
	case config.Socket == config.Path || strings.HasPrefix(config.Socket, config.Path+"/") || strings.HasPrefix(config.Path, config.Socket+"/"):
		return config, servicehook.Invalid(errors.New("the socket and the cache path must not contain each other"))
	case config.MaxSize < 0:
		return config, servicehook.Invalid(fmt.Errorf("negative cache size %d", config.MaxSize))
	}
	return config, nil
}

func cleanAbsolute(p string) bool {
	return strings.HasPrefix(p, "/") && path.Clean(p) == p && !strings.ContainsAny(p, "\x00\r\n")
}

// Config returns a copy of the configuration that the lease started the
// daemon with, its defaults filled in. It is descriptive only: changing the
// copy changes nothing that the lease's methods act on.
//
//purpose:handoff
func (l *ImmutableObjectCacheLease) Config() ImmutableObjectCache {
	return l.config
}

// ClientOptions returns the Ceph options that make a librbd client in the
// lease's container use the cache, for a ceph.conf section, the rbd CLI
// (as --name=value) or rados.Rados(conf=...).
//
//purpose:handoff
func (l *ImmutableObjectCacheLease) ClientOptions() map[string]string {
	return map[string]string{
		"rbd_parent_cache_enabled":    "true",
		"rbd_plugins":                 "parent_cache",
		"immutable_object_cache_sock": l.config.Socket,
	}
}

// Status reports the daemon and the cache directory.
//
//purpose:observation
func (l *ImmutableObjectCacheLease) Status(ctx context.Context) (ImmutableObjectCacheStatus, error) {
	if err := clusterutil.LockMutex(ctx, &l.mu); err != nil {
		return ImmutableObjectCacheStatus{}, err
	}
	defer l.mu.Unlock()
	if l.complete {
		return ImmutableObjectCacheStatus{}, servicehook.Invalid(errors.New("the immutable object cache lease was restored"))
	}
	return l.status(ctx)
}

func (l *ImmutableObjectCacheLease) status(ctx context.Context) (ImmutableObjectCacheStatus, error) {
	out, err := immutableObjectCacheOp(ctx, l.client, l.owner, "status", strconv.Itoa(l.pid), l.config.Socket, l.adminSocket, l.config.Path, l.pidFile)
	if err != nil {
		return ImmutableObjectCacheStatus{}, fmt.Errorf("read the immutable object cache: %w", err)
	}
	return parseImmutableObjectCacheStatus(out)
}

// Stop stops the daemon, with SIGTERM and then SIGKILL, and keeps the cache
// directory and socket file: librbd clients that open an image afterwards
// fail to register with the cache and read the parents from RADOS. A daemon
// that already exited needs no stop. Restore operations and new cache path
// claims in the same client container serialize their filesystem changes.
//
//purpose:condition
func (l *ImmutableObjectCacheLease) Stop(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &l.mu); err != nil {
		return err
	}
	defer l.mu.Unlock()
	return l.stop(ctx)
}

// stop reconciles the reservation, launcher and daemon after a lost reply.
func (l *ImmutableObjectCacheLease) stop(ctx context.Context) error {
	if l.resourcesRemoved || l.complete {
		return nil
	}
	if !l.launchSent {
		if l.reserveMarker != "" {
			if err := supervised.Cancel(ctx, l.client, immutableCacheReserveLabel, l.reserveMarker); err != nil {
				return err
			}
			l.reserveMarker = ""
		}
		return nil
	}
	out, err := l.cleanupOp(ctx, "stop", strconv.Itoa(l.pid), l.config.Socket, l.pidFile)
	if err != nil {
		return fmt.Errorf("stop the immutable object cache: %w", err)
	}
	stopped, err := parseImmutableObjectCacheFlag(out, "stopped")
	if err != nil {
		return err
	}
	if !stopped {
		return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: "stop the immutable object cache",
			Err: errors.New("could not confirm daemon startup has settled and the owned process has stopped")}
	}
	return nil
}

// Restore stops the daemon if it runs and removes its socket, admin socket,
// PID file and cached objects. It removes the cache directory only when the
// lease created it. A missing cache directory needs no cleanup. If a private
// reservation, the cache directory or a published file was replaced, Restore
// preserves the replacement and reports a conflict. Restore verifies its private
// reservations against independent witnesses before reading or deleting them.
// Restore moves each published name into its private reservation before
// checking the inode it can unlink. If an outside writer replaces a name
// during that move, the name may briefly be absent. Restore puts the
// replacement back only if the name is vacant. If another writer already
// bound the name, the error identifies the retained entry for recovery.
// If a writer adds a child while Restore moves a lease-created cache directory,
// Restore cleans its cache subtree and returns the directory with the child to
// the vacant public path. An occupied path leaves the directory held for retry.
// A repeated call after success does nothing.
//
//purpose:construction,lifetime
func (l *ImmutableObjectCacheLease) Restore(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if err := clusterutil.LockMutex(ctx, &l.mu); err != nil {
		return err
	}
	defer l.mu.Unlock()
	return l.restore(ctx)
}

func (l *ImmutableObjectCacheLease) restore(ctx context.Context) error {
	if l.complete {
		return nil
	}
	if err := l.stop(ctx); err != nil {
		return err
	}
	created := "0"
	if l.createdPath {
		created = "1"
	}
	if l.launchSent && !l.resourcesRemoved {
		if err := l.confirmRemoval(ctx, "remove", l.config.Path, l.config.Socket, l.adminSocket, l.pidFile, created); err != nil {
			return err
		}
		l.resourcesRemoved = true
	}
	if !l.controlsReleased {
		var absentStage string
		if l.resourcesRemoved && !l.createdPath {
			absentStage = l.stageDirectory()
		}
		if err := l.confirmRemoval(ctx, "release-reservation", append([]string{l.uncertainReservation, absentStage}, l.reservations...)...); err != nil {
			return err
		}
		l.controlsReleased = true
	}
	if err := l.confirmRemoval(ctx, "forget-reservation", l.reservations...); err != nil {
		return err
	}
	if err := l.confirmRemoval(ctx, "unclaim", l.claim, l.pidFile+".lease"); err != nil {
		return err
	}
	l.complete = true
	return nil
}

func (l *ImmutableObjectCacheLease) stageDirectory() string {
	return rbdcache.StageDirectory(l.config.Path, l.pidFile, l.createdPath)
}

func (l *ImmutableObjectCacheLease) confirmRemoval(ctx context.Context, op string, args ...string) error {
	out, err := l.cleanupOp(ctx, op, args...)
	if err != nil {
		return fmt.Errorf("remove the immutable object cache files: %w", err)
	}
	fields, err := out.fields("removed", "held")
	if err != nil {
		return err
	}
	removed, err := fields.flag("removed")
	if err != nil {
		return err
	}
	if _, held := fields.values["held"]; held && (removed || op != "remove") {
		return fields.errorf("held", "a retained public entry requires an incomplete remove")
	}
	if !removed {
		if held, ok := fields.values["held"]; ok {
			if _, err := fields.oneOf("held", "socket", "admin", "pidfile", "root", "marker"); err != nil {
				return err
			}
			if held == "root" || held == "marker" {
				slot := "reclaimed"
				if held == "root" {
					slot = "root.handoff"
				}
				recovery := path.Join(l.stageDirectory(), slot)
				return fmt.Errorf("immutable cache: retained a conflicting %s entry at %s; inspect it and the cache path before retrying", held, recovery)
			}
			recovery := path.Join(l.pidFile+".lease", held+".handoff")
			alias := path.Join("/tmp", "tc-ioc-"+path.Base(l.pidFile), held+".handoff")
			return fmt.Errorf("immutable cache: retained a conflicting %s entry at %s (short path %s); inspect it and the public name before retrying", held, recovery, alias)
		}
		if op == "release-reservation" && l.uncertainReservation != "" {
			return fmt.Errorf("restore immutable cache: could not authenticate reservation %s or its unpublished seed %s.pending-%s; preserve any replacement and inspect before retrying", l.uncertainReservation, l.uncertainReservation, l.owner)
		}
		return fmt.Errorf("remove the immutable object cache files: %s could not verify ownership; inspect the cache path %s and reservations %s before retrying", op, l.config.Path, strings.Join(l.reservations, ", "))
	}
	return nil
}

// cleanupOp fences a dispatch that may still arrive after a lost Exec reply.
// The shell's flock is inherited by any rm, mv or find still running after the
// supervisor reaps its direct child. The next command waits for that lock under
// its own caller context. There is no separate duration cap on cache cleanup.
func (l *ImmutableObjectCacheLease) cleanupOp(ctx context.Context, op string, args ...string) (immutableObjectCacheOutput, error) {
	const label = "reconcile the immutable object cache"
	if l.cleanupMarker != "" {
		if err := supervised.Cancel(ctx, l.client, label, l.cleanupMarker); err != nil {
			return immutableObjectCacheOutput{}, err
		}
		l.cleanupMarker = ""
	}
	argv := append([]string{"sh", "-c", immutableObjectCacheScript, l.owner, op}, args...)
	limit := 0
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return immutableObjectCacheOutput{}, context.DeadlineExceeded
		}
		// The shell accepts whole seconds. Round up so it does not shorten
		// the caller's deadline, and never pass zero for a bounded context.
		seconds := int64((remaining-1)/time.Second) + 1
		limit = int(min(seconds, int64(math.MaxInt)))
	}
	report, err := runImmutableCacheCommand(ctx, l.client, label, limit, 1024, argv...)
	if err != nil {
		l.cleanupMarker, _ = supervised.Unconfirmed(err)
		return immutableObjectCacheOutput{}, err
	}
	if report.TimedOut {
		return immutableObjectCacheOutput{}, context.DeadlineExceeded
	}
	if report.ExitCode != 0 || report.StdoutTruncated {
		return immutableObjectCacheOutput{}, fmt.Errorf("immutable cache %s command failed with exit %d", op, report.ExitCode)
	}
	return immutableObjectCacheOutput{op: op, out: report.Stdout}, nil
}

// runImmutableCacheCommand runs argv in the caller's client as every cache
// command runs: through the fixture's supervised runner, with limit seconds
// (0 for the runner's default) and at most stdoutLimit bytes of output (0 for
// all).
func runImmutableCacheCommand(ctx context.Context, client testcontainers.Container, label string, limit, stdoutLimit int, argv ...string) (supervised.Report, error) {
	return multicluster.Run(ctx, multicluster.Command{Target: client, Label: label, Limit: limit, StdoutLimit: stdoutLimit, Argv: argv})
}

// immutableObjectCacheOp runs one operation of immutableObjectCacheScript and
// returns its key=value lines, unvalidated: each operation's parser checks
// the fields it needs.
func immutableObjectCacheOp(ctx context.Context, client testcontainers.Container, key, op string, args ...string) (immutableObjectCacheOutput, error) {
	out, err := multicluster.Exec(ctx, client, append([]string{"sh", "-c", immutableObjectCacheScript, key, op}, args...)...)
	if err != nil {
		return immutableObjectCacheOutput{}, err
	}
	return immutableObjectCacheOutput{op: op, out: out}, nil
}

// immutableCacheInspectKey is the $0 of the inspect operation. Every other
// operation passes its lease's owner, a UUID, as the key that ownership
// marks carry; inspect runs before a lease exists, so it passes sh, the
// usual $0 of sh -c, which no owner equals.
const immutableCacheInspectKey = "sh"

// inspectImmutableObjectCache reports the prerequisites of the client
// container and the state of the configured socket and cache path.
func inspectImmutableObjectCache(ctx context.Context, client testcontainers.Container, config ImmutableObjectCache) (immutableObjectCacheInspection, error) {
	out, err := immutableObjectCacheOp(ctx, client, immutableCacheInspectKey, "inspect", config.Path, config.Socket)
	if err != nil {
		return immutableObjectCacheInspection{}, err
	}
	return parseImmutableObjectCacheInspection(out)
}

// start launches the daemon with the lease's paths and the inspected state.
func (l *ImmutableObjectCacheLease) start(ctx context.Context, state immutableObjectCacheInspection) (immutableObjectCacheStart, error) {
	c := l.config
	out, err := immutableObjectCacheOp(ctx, l.client, l.owner, "start", c.ID, c.Path, c.Socket,
		strconv.FormatInt(c.MaxSize, 10), l.adminSocket, l.pidFile, state.path, state.identity, state.claim)
	if err != nil {
		return immutableObjectCacheStart{}, err
	}
	started, err := parseImmutableObjectCacheStart(out)
	started.replied = true
	return started, err
}
