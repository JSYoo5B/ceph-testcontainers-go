package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// minTimeout is the MDSMonitor's lower bound for both values.
const minTimeout = 30 * time.Second

// readbackTimeout bounds the readback after a write, which outlives
// cancellation of the caller's context.
const readbackTimeout = 5 * time.Second

// Limits are the filesystem's MDSMap client session limits, session_timeout
// and session_autoclose.
// A silent client whose capabilities nobody wants stays open until Autoclose.
// Once another client asks for its capabilities, the MDS evicts it as soon as
// Timeout passes. With Ceph's default mds_session_blocklist_on_timeout the
// evicted address is blocklisted. These are filesystem settings, not central
// configuration, so override.SetConfig cannot change them. Native values are
// whole seconds.
type Limits struct {
	Timeout, Autoclose time.Duration
}

// Session is one client session reported by an active MDS rank. A client
// with sessions on several ranks appears once per rank. Address is the
// session's IP:port/nonce, the same form BlocklistEntries reports, so an
// evicted session can be matched to its blocklist entry. EntityID, Hostname,
// Root and PID come from the metadata the client sent when it opened the
// session.
type Session struct {
	Rank     int
	ID       uint64
	Address  string
	State    string
	EntityID string
	Hostname string
	Root     string
	PID      string
	Caps     int
}

// TimeoutsOverrideHandle manages restoration of both session limits,
// retaining prior state and ownership even when application is uncertain.
// Copies share restoration state. Retain a non-nil result even on error: a
// lost reply can leave either value changed.
type TimeoutsOverrideHandle struct {
	filesystem *fsbase.Core
	state      *timeoutsState
}

type timeoutsState struct {
	fsbase.OverrideRecord
	previous, applied Limits
}

// timeoutsSubject names the timeouts override in its refusals.
const timeoutsSubject = "session timeouts override"

type nativeLimits struct {
	SessionTimeout   *int64 `json:"session_timeout"`
	SessionAutoclose *int64 `json:"session_autoclose"`
}

type nativeSession struct {
	ID     uint64 `json:"id"`
	State  string `json:"state"`
	Caps   int    `json:"num_caps"`
	Entity struct {
		Addr struct {
			Addr  string `json:"addr"`
			Nonce uint64 `json:"nonce"`
		} `json:"addr"`
	} `json:"entity"`
	Metadata struct {
		EntityID string `json:"entity_id"`
		Hostname string `json:"hostname"`
		Root     string `json:"root"`
		PID      string `json:"pid"`
	} `json:"client_metadata"`
}

// coreOf returns the foundation core of fs; nil for a nil fs.
func coreOf(fs *cephfs.Filesystem) *fsbase.Core {
	if fs == nil {
		return nil
	}
	return fsbase.Of(fs)
}

// Timeouts reads both session limits of fs from its current MDSMap.
//
//purpose:observation
func Timeouts(ctx context.Context, fs *cephfs.Filesystem) (Limits, error) {
	return timeouts(ctx, coreOf(fs))
}

func timeouts(ctx context.Context, fs *fsbase.Core) (Limits, error) {
	ctx, fsID, done, err := begin(ctx, fs)
	if err != nil {
		return Limits{}, err
	}
	defer done()
	return readLimits(ctx, fs.Volumes(), fsID)
}

// OverrideTimeouts sets both session limits of fs so a test can observe
// evicted clients in seconds instead of Ceph's default 60 and 300 seconds.
// Each value must be a whole number of seconds and at least 30 seconds, the
// native minimum. Only one handle per filesystem may be active. The native CLI
// changes one value per command, so apply and restore are not atomic.
//
//purpose:condition
func OverrideTimeouts(ctx context.Context, fs *cephfs.Filesystem, requested Limits) (*TimeoutsOverrideHandle, error) {
	return overrideTimeouts(ctx, coreOf(fs), requested)
}

func overrideTimeouts(ctx context.Context, fs *fsbase.Core, requested Limits) (*TimeoutsOverrideHandle, error) {
	if err := validateLimits(requested); err != nil {
		return nil, err
	}
	ctx, fsID, done, err := begin(ctx, fs)
	if err != nil {
		return nil, err
	}
	defer done()
	overrides := overridesOf(fs)
	if active := overrides.timeouts[fs]; active != nil && !active.Restored {
		return nil, fsbase.OverrideActive(timeoutsSubject)
	}
	previous, err := readLimits(ctx, fs.Volumes(), fsID)
	if err != nil {
		return nil, err
	}
	state := &timeoutsState{OverrideRecord: fsbase.OverrideRecord{FSID: fsID}, previous: previous, applied: requested}
	overrides.timeouts[fs] = state
	change := &TimeoutsOverrideHandle{filesystem: fs, state: state}
	return change, writeLimits(ctx, &state.OverrideRecord, fs.Volumes(), fsID, previous, requested)
}

// Restore returns both limits to the values captured before the change. It is
// idempotent across handle copies. A value that is neither the applied nor the
// captured one is an outside edit and is refused rather than overwritten.
//
// After an outside edit of one limit, Restore writes the captured value back
// to the other limit when it still holds the applied value, then releases
// the slot. All handle copies retain the ceph.ErrInvalidRequest refusal. A
// failed write-back keeps the slot, so Restore can be retried.
//
//purpose:condition,lifetime
func (change *TimeoutsOverrideHandle) Restore(ctx context.Context) error {
	if change == nil || change.filesystem == nil || change.state == nil {
		return fsbase.OverrideUnavailable(timeoutsSubject)
	}
	fs, state := change.filesystem, change.state
	overrides := func() *overrides { return overridesOf(fs) }
	return fs.RestoreOverride(ctx, fsbase.Override{
		Subject: timeoutsSubject,
		Record:  &state.OverrideRecord,
		Tracked: func() bool { return overrides().timeouts[fs] == state },
		Restore: func(ctx context.Context, fsID int64) error {
			current, err := readLimits(ctx, fs.Volumes(), fsID)
			if err != nil {
				return err
			}
			if ownedSessionValue(current.Timeout, state.previous.Timeout, state.applied.Timeout) &&
				ownedSessionValue(current.Autoclose, state.previous.Autoclose, state.applied.Autoclose) {
				return writeLimits(ctx, &state.OverrideRecord, fs.Volumes(), fsID, current, state.previous)
			}
			back := current
			if current.Timeout == state.applied.Timeout {
				back.Timeout = state.previous.Timeout
			}
			if current.Autoclose == state.applied.Autoclose {
				back.Autoclose = state.previous.Autoclose
			}
			if back != current {
				if err := writeLimits(ctx, &state.OverrideRecord, fs.Volumes(), fsID, current, back); err != nil {
					return err
				}
			}
			return state.Displace(fmt.Errorf("CephFS session timeouts changed outside this override: %+v", current))
		},
		Forget: func() { delete(overrides().timeouts, fs) },
	})
}

// ownedSessionValue accepts either side of an interrupted apply or restore.
func ownedSessionValue(value, previous, applied time.Duration) bool {
	return value == previous || value == applied
}

// List lists the client sessions of fs from every active rank, including the
// fixture's own short-lived libcephfs probes. Filter by Hostname or EntityID
// to find a particular client. It reads native state only. The active ranks
// must belong to the filesystem's FSMap ID, and each rank's daemon is asked
// by its GID. When a rank's read fails, the sessions of the ranks read before
// it are returned with the error.
//
//purpose:observation
func List(ctx context.Context, fs *cephfs.Filesystem) ([]Session, error) {
	return list(ctx, coreOf(fs))
}

// list reads the active ranks of the admitted filesystem's FSMap ID and asks
// each rank's daemon by its GID, so that no read resolves the filesystem's
// name again.
func list(ctx context.Context, fs *fsbase.Core) ([]Session, error) {
	ctx, fsID, done, err := begin(ctx, fs)
	if err != nil {
		return nil, err
	}
	defer done()
	ranks, err := fs.ActiveRanks(ctx)
	if err != nil {
		return nil, err
	}
	if ranks.FilesystemID != fsID {
		return nil, servicehook.Invalid(fmt.Errorf("the FSMap reports FSMap ID %d for CephFS %q instead of %d: the filesystem was recreated under the same name", ranks.FilesystemID, fs.Name(), fsID))
	}
	var sessions []Session
	for _, mds := range ranks.Active {
		if mds.GID == 0 {
			return sessions, fmt.Errorf("CephFS %q rank %d has no daemon GID", fs.Name(), mds.Rank)
		}
		ranked, err := readSessions(ctx, fs, "mds."+strconv.FormatUint(mds.GID, 10), mds.Rank)
		if err != nil {
			return sessions, err
		}
		sessions = append(sessions, ranked...)
	}
	return sessions, nil
}

// rankSessions reads the session list of one active rank of fs by its
// name and rank; a Watch sample brackets it with two rank reads.
func rankSessions(ctx context.Context, fs *fsbase.Core, rank int) ([]Session, error) {
	return readSessions(ctx, fs, "mds."+fs.Name()+":"+strconv.Itoa(rank), rank)
}

// readSessions reads the session list of the MDS daemon target, which holds
// rank of fs.
func readSessions(ctx context.Context, fs *fsbase.Core, target string, rank int) ([]Session, error) {
	data, err := fs.Cluster().Ceph(ctx, "tell", target, "session", "ls", "--format", "json")
	if err != nil {
		return nil, fmt.Errorf("list sessions of CephFS %q rank %d: %w", fs.Name(), rank, err)
	}
	return parseSessions(data, rank)
}

func parseSessions(data []byte, rank int) ([]Session, error) {
	var native []nativeSession
	if err := json.Unmarshal(data, &native); err != nil || native == nil {
		return nil, fmt.Errorf("decode CephFS sessions of rank %d", rank)
	}
	sessions := make([]Session, 0, len(native))
	for _, session := range native {
		if session.ID == 0 || session.State == "" || session.Entity.Addr.Addr == "" {
			return nil, fmt.Errorf("CephFS session of rank %d lacks its client identity", rank)
		}
		sessions = append(sessions, Session{
			Rank: rank, ID: session.ID, State: session.State, Caps: session.Caps,
			Address:  session.Entity.Addr.Addr + "/" + strconv.FormatUint(session.Entity.Addr.Nonce, 10),
			EntityID: session.Metadata.EntityID, Hostname: session.Metadata.Hostname,
			Root: session.Metadata.Root, PID: session.Metadata.PID,
		})
	}
	return sessions, nil
}

func validateLimits(requested Limits) error {
	for _, value := range []struct {
		name  string
		value time.Duration
	}{{"Timeout", requested.Timeout}, {"Autoclose", requested.Autoclose}} {
		if value.value%time.Second != 0 {
			return servicehook.Invalid(fmt.Errorf("CephFS session %s must be a whole number of seconds", value.name))
		}
		if value.value < minTimeout || value.value/time.Second > math.MaxInt32 {
			return servicehook.Invalid(fmt.Errorf("CephFS session %s must be between 30s and %ds", value.name, math.MaxInt32))
		}
	}
	return nil
}

// begin serializes with other CephFS setup and confirms that fs is still the
// cluster's active owned filesystem, as fsbase.Core.AdmitOwned does; a
// filesystem that is not, such as one of a terminated cluster, is refused with
// ceph.ErrInvalidRequest.
func begin(ctx context.Context, fs *fsbase.Core) (context.Context, int64, func(), error) {
	return fs.AdmitOwned(ctx)
}

func readLimits(ctx context.Context, v fsbase.VolumeCommands, fsID int64) (Limits, error) {
	var limits nativeLimits
	if err := v.ReadMDSMap(ctx, fsID, "session timeouts", &limits); err != nil {
		return Limits{}, err
	}
	return checkLimits(limits)
}

func checkLimits(limits nativeLimits) (Limits, error) {
	if limits.SessionTimeout == nil || limits.SessionAutoclose == nil {
		return Limits{}, errors.New("decode CephFS session timeouts")
	}
	return Limits{
		Timeout:   time.Duration(*limits.SessionTimeout) * time.Second,
		Autoclose: time.Duration(*limits.SessionAutoclose) * time.Second,
	}, nil
}

// writeLimits changes only differing values and confirms the result with a
// readback that survives cancellation of the caller's context.
func writeLimits(ctx context.Context, record *fsbase.OverrideRecord, v fsbase.VolumeCommands, fsID int64, current, target Limits) error {
	for _, field := range []struct {
		name          string
		current, want time.Duration
	}{{"session_timeout", current.Timeout, target.Timeout}, {"session_autoclose", current.Autoclose, target.Autoclose}} {
		if field.current == field.want {
			continue
		}
		if err := record.Write(ctx, v, "fs", "set", v.Name(), field.name, strconv.FormatInt(int64(field.want/time.Second), 10)); err != nil {
			return fmt.Errorf("set CephFS %q %s: %w", v.Name(), field.name, err)
		}
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readbackTimeout)
	defer cancel()
	stored, err := readLimits(readCtx, v, fsID)
	if err != nil {
		return err
	}
	if stored != target {
		return fmt.Errorf("CephFS session timeouts readback is %+v, want %+v", stored, target)
	}
	return nil
}

// overrideKind is the cluster extension that holds the session overrides of
// every filesystem of the cluster.
const overrideKind = "cephfs/session.overrides"

// overrides are the session overrides of each filesystem of one cluster that
// are not restored yet, keyed by the filesystem's core: at most one timeouts
// override, one new-session refusal and one required client features override
// per filesystem. The setup gate of the
// cluster's filesystem registry, which every session operation holds through
// begin, guards them, so they have no lock of their own. A removed
// filesystem's entries stay but are inert: no operation admits that core
// again, and a filesystem created later under the same name gets a new core.
// They live as long as their cluster.
type overrides struct {
	timeouts map[*fsbase.Core]*timeoutsState
	refusals map[*fsbase.Core]*refusalState
	features map[*fsbase.Core]*featuresState
}

// overridesOf returns the overrides of the cluster of core. The caller holds
// the setup gate.
func overridesOf(core *fsbase.Core) *overrides {
	return servicehook.Extension(core.Cluster(), overrideKind, func() any {
		return &overrides{timeouts: make(map[*fsbase.Core]*timeoutsState), refusals: make(map[*fsbase.Core]*refusalState),
			features: make(map[*fsbase.Core]*featuresState)}
	}).(*overrides)
}
