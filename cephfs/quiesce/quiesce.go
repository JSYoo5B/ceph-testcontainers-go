package quiesce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// Config bounds reaching the I/O pause and its lifetime. Both durations must
// be at least one second. Expiration is a native safety timer; observing
// Status does not extend it. This fixture does not pause processes.
type Config struct {
	Timeout, Expiration time.Duration
}

// State describes one native set. Version changes on native state transitions
// or edits. Members are native file: paths, not mutable handle fields.
type State struct {
	ID      string
	Version uint64
	State   string
	// TODO(v2): Change Timeout and Expiration to time.Duration. Comparisons
	// with untyped constants would still compile but compare nanoseconds.

	// Timeout and Expiration are native durations in seconds.
	Timeout, Expiration float64
	Members             []string
}

// Set owns a newly created, unique native quiesce set. Copies share state.
// Release confirms the captured QUIESCED version, so an outside edit or
// expiration cannot masquerade as a consistent checkpoint. An uncertain create
// may return a non-nil handle plus an error. If Start's readback confirmed the
// QUIESCED version, Release can use it even after a lost create reply. If the
// readback failed, the handle supports inspection only. The native timers
// bound the pause and terminating the cluster disposes of its sets. Never
// externally edit this set ID.
type Set struct {
	filesystem *fsbase.Core
	state      *setRecord
}

type setRecord struct {
	id                                    string
	filesystemID                          int64
	members                               []string
	version                               uint64
	confirmed, releaseAttempted, released bool
	await                                 time.Duration
}

// ID returns the native quiesce set ID, for example to inspect it with
// ceph fs quiesce <fs> --set-id <id> --query.
//
//purpose:observation
func (q *Set) ID() string {
	if q == nil || q.state == nil {
		return ""
	}
	return q.state.id
}

// Start pauses I/O to confirmed owned subvolumes of fs as one native set. It
// uses --if-version=0 to create exclusively, validates every current resource
// identity, and awaits QUIESCED with finite native timeout and expiration.
// Existing sets and application writers remain caller-owned. Take checkpoints
// with client/admin APIs while paused, then explicitly Release. Multiple native
// sets can overlap paths; releasing this set does not cancel other sets.
//
// A create or readback error can return a Set. Use Status to inspect it. If
// Start could not confirm the native identity, settings and version, the handle
// cannot issue a release. A pause then ends through the native timers or
// when the fixture is terminated. If the active MGR lacks fs quiesce,
// Start returns ceph.ErrUnsupported before attempting to create a set.
//
//purpose:condition
func Start(ctx context.Context, fs *cephfs.Filesystem, volumes []*subvolume.Subvolume, config Config) (*Set, error) {
	var core *fsbase.Core
	if fs != nil {
		core = fsbase.Of(fs)
	}
	members := make([]*volbase.Volume, len(volumes))
	for i, volume := range volumes {
		if volume != nil {
			members[i] = volbase.Of(volume)
		}
	}
	return start(ctx, core, members, config)
}

func start(ctx context.Context, fs *fsbase.Core, volumes []*volbase.Volume, config Config) (*Set, error) {
	if config.Timeout < time.Second || config.Expiration < time.Second || len(volumes) == 0 {
		return nil, servicehook.Invalid(errors.New("quiesce requires subvolumes and timeout/expiration of at least one second"))
	}
	for _, volume := range volumes {
		if fs == nil || volume == nil || volume.Core != fs {
			return nil, servicehook.Invalid(errors.New("quiesce members must be confirmed subvolumes owned by this filesystem"))
		}
	}
	ctx, fsID, done, err := volbase.Begin(ctx, fs)
	if err != nil {
		return nil, err
	}
	defer done()
	members := make([]string, 0, len(volumes))
	names := make([]string, 0, len(volumes))
	for _, identity := range volumes {
		if !identity.Ready || identity.Removed {
			return nil, servicehook.Invalid(errors.New("quiesce member is not live and confirmed"))
		}
		info, err := fs.Volumes().SubvolumeInfo(ctx, identity.Name, identity.Group)
		if err != nil {
			return nil, err
		}
		if err := identity.CheckIdentity(fsID, info.Path, info.CreatedAt); err != nil {
			return nil, err
		}
		member := "file:" + identity.Path
		if slices.Contains(members, member) {
			return nil, servicehook.Invalid(errors.New("quiesce members must be distinct"))
		}
		members = append(members, member)
		name := identity.Name
		if identity.Group != "" {
			name = identity.Group + "/" + name
		}
		names = append(names, name)
	}
	listed, err := mgrcommand.Listed(ctx, fs.Cluster(), "fs", "quiesce")
	if err != nil {
		return nil, err
	}
	if !listed {
		facts, _ := ceph.FactsOf(fs.Cluster())
		return nil, &ceph.OperationError{Kind: ceph.ErrUnsupported, Op: "start CephFS quiesce", Target: "cluster", Capability: "fs quiesce", Version: facts.CephVersion, Err: errors.New("active MGR does not list fs quiesce")}
	}
	slices.Sort(members)
	q := &Set{filesystem: fs, state: &setRecord{
		id: "tc-" + uuid.NewString(), filesystemID: fsID, members: members, await: config.Timeout,
	}}
	args := []string{"fs", "quiesce", fs.Name(), "--set-id", q.state.id, "--if-version", "0",
		"--timeout", quiesceSeconds(config.Timeout), "--expiration", quiesceSeconds(config.Expiration),
		"--await-for", quiesceSeconds(config.Timeout)}
	args = append(args, names...)
	_, setErr := fs.Cluster().Ceph(ctx, args...)
	readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	state, readErr := q.read(readCtx)
	if readErr == nil {
		q.state.version, q.state.confirmed = state.Version, true
		if state.Timeout != quiesceNativeSeconds(config.Timeout) || state.Expiration != quiesceNativeSeconds(config.Expiration) {
			readErr = errors.New("native quiesce timeout/expiration differs from request")
			q.state.confirmed = false
		} else if state.State != "QUIESCED" {
			readErr = fmt.Errorf("native quiesce set is %s, not QUIESCED", state.State)
		}
	}
	return q, errors.Join(setErr, readErr)
}

func quiesceSeconds(duration time.Duration) string {
	return strconv.FormatFloat(duration.Seconds(), 'f', 6, 64)
}

func quiesceNativeSeconds(duration time.Duration) float64 {
	seconds, _ := strconv.ParseFloat(quiesceSeconds(duration), 64)
	return seconds
}

// Status queries this set without renewing the native expiration timer. It
// verifies filesystem and exact nonexcluded members; it does not adopt new
// versions as permission to release an externally edited set.
//
//purpose:observation
func (q *Set) Status(ctx context.Context) (*State, error) {
	if q == nil || q.filesystem == nil || q.state == nil {
		return nil, fsbase.OverrideUnavailable("quiesce handle")
	}
	return q.status(ctx, volbase.Begin)
}

// status is one admitted read of the set through begin: volbase.Begin for
// Status, volbase.BeginObservation for a watch.
func (q *Set) status(ctx context.Context, begin func(context.Context, *fsbase.Core) (context.Context, int64, func(), error)) (*State, error) {
	ctx, done, err := q.admit(ctx, begin)
	if err != nil {
		return nil, err
	}
	defer done()
	return q.read(ctx)
}

// admit begins one operation on the set's filesystem through begin and
// refuses a filesystem that is no longer the one the set was created on.
// After success the caller runs done.
func (q *Set) admit(ctx context.Context, begin func(context.Context, *fsbase.Core) (context.Context, int64, func(), error)) (context.Context, func(), error) {
	ctx, fsID, done, err := begin(ctx, q.filesystem)
	if err != nil {
		return ctx, nil, err
	}
	if fsID != q.state.filesystemID {
		done()
		return ctx, nil, servicehook.Invalid(ownershipError("quiesce filesystem was replaced"))
	}
	return ctx, done, nil
}

// ownershipError is a read that shows the set is no longer the one this
// handle created: a replaced filesystem, an absent set or changed members. No
// later read can undo it.
type ownershipError string

func (e ownershipError) Error() string { return string(e) }

// Release resumes this set's I/O only at its captured QUIESCED version, using
// native optimistic concurrency. Expired/timed-out/canceled sets are reported as
// errors, so a test cannot treat an interrupted checkpoint as consistent. Lost
// create replies permit release only if Start confirmed the QUIESCED version.
// A later Status or Watch cannot grant release authority. Lost release
// replies can be retried. While the attempted release is RELEASING, retry
// Release to confirm completion. Confirmed RELEASED copies become no-ops. Native set
// records are retained by the QDB and disposed of with the cluster.
//
//purpose:condition,lifetime
func (q *Set) Release(ctx context.Context) error {
	if q == nil || q.filesystem == nil || q.state == nil {
		return fsbase.OverrideUnavailable("quiesce handle")
	}
	fs := q.filesystem
	ctx, done, err := q.admit(ctx, volbase.Begin)
	if err != nil {
		return err
	}
	defer done()
	if q.state.released {
		return nil
	}
	if !q.state.confirmed {
		return servicehook.Invalid(errors.New("quiesce creation was not confirmed; inspect native state or await expiration"))
	}
	current, err := q.read(ctx)
	if err != nil {
		return err
	}
	if q.state.releaseAttempted {
		switch current.State {
		case "RELEASING":
			return servicehook.Invalid(errors.New("native release is still in progress; retry Release"))
		case "RELEASED":
			q.state.released = true
			return nil
		}
	}
	if current.State != "QUIESCED" || current.Version != q.state.version {
		return servicehook.Invalid(fmt.Errorf("quiesce state/version changed (%s/%d); checkpoint release refused", current.State, current.Version))
	}
	q.state.releaseAttempted = true
	_, setErr := fs.Cluster().Ceph(ctx, "fs", "quiesce", fs.Name(), "--set-id", q.state.id,
		"--release", "--if-version", strconv.FormatUint(q.state.version, 10), "--await-for", quiesceSeconds(q.state.await))
	readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	current, readErr := q.read(readCtx)
	if readErr == nil {
		if current.State == "RELEASED" {
			q.state.released = true
		} else {
			readErr = fmt.Errorf("native release is %s", current.State)
		}
	}
	return errors.Join(setErr, readErr)
}

func (q *Set) read(ctx context.Context) (*State, error) {
	data, err := q.filesystem.Cluster().Ceph(ctx, "fs", "quiesce", q.filesystem.Name(), "--set-id", q.state.id, "--query", "--format", "json")
	if err != nil {
		return nil, err
	}
	state, err := decodeSet(data, q.state.id)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(state.Members, q.state.members) {
		return nil, ownershipError("native quiesce members changed; refusing ownership")
	}
	return state, nil
}

func decodeSet(data []byte, id string) (*State, error) {
	var database struct {
		Sets map[string]struct {
			Version    uint64   `json:"version"`
			Timeout    *float64 `json:"timeout"`
			Expiration *float64 `json:"expiration"`
			State      struct {
				Name string `json:"name"`
			} `json:"state"`
			Members map[string]struct {
				Excluded *bool `json:"excluded"`
			} `json:"members"`
		} `json:"sets"`
	}
	if err := json.Unmarshal(data, &database); err != nil {
		return nil, errors.New("decode native quiesce database")
	}
	if database.Sets == nil {
		return nil, errors.New("native quiesce sets are missing")
	}
	set, exists := database.Sets[id]
	if !exists {
		return nil, ownershipError("native quiesce set is absent")
	}
	if len(database.Sets) != 1 || set.Version == 0 || len(set.Members) == 0 || set.Timeout == nil || set.Expiration == nil || *set.Timeout < 0 || *set.Expiration < 0 {
		return nil, errors.New("native quiesce set is absent or incomplete")
	}
	if !slices.Contains([]string{"QUIESCING", "QUIESCED", "RELEASING", "RELEASED", "EXPIRED", "TIMEDOUT", "CANCELED", "FAILED"}, set.State.Name) {
		return nil, errors.New("unsupported native quiesce state")
	}
	members := make([]string, 0, len(set.Members))
	for path, member := range set.Members {
		if member.Excluded == nil {
			return nil, errors.New("native quiesce member lacks excluded state")
		}
		if *member.Excluded || len(path) < 7 || path[:6] != "file:/" {
			return nil, ownershipError("native quiesce has excluded or unsupported members")
		}
		members = append(members, path)
	}
	slices.Sort(members)
	return &State{ID: id, Version: set.Version, State: set.State.Name, Timeout: *set.Timeout, Expiration: *set.Expiration, Members: members}, nil
}
