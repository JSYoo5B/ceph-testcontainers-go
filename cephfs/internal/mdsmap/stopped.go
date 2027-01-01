package mdsmap

import (
	"errors"
	"slices"
	"strconv"
)

// StoppedExpectation is every value the stopped-MDS decoder compares the
// native global map with; the decoder keeps no reference to their source.
type StoppedExpectation struct {
	// TargetName is the stopped daemon's immutable name, which must be absent.
	TargetName string
	// Filesystem is the configured name of the owned filesystem.
	Filesystem string
	// Native is the identity captured at creation; it must not be nil.
	Native *Native
	// Pools is the native pool identity read for this decode.
	Pools *Pools
	// ActiveMDS, StandbyMDS and StandbyReplay are the configured policy.
	ActiveMDS, StandbyMDS int
	StandbyReplay         bool
}

// StoppedState is the accepted result of decoding the global map.
type StoppedState struct {
	Scope *Scope
	// Registered are the names of the owned filesystem's assigned members and
	// of the standbys that can join it.
	Registered map[string]bool
}

var (
	// errStoppedTarget refuses a map that still names the stopped daemon.
	errStoppedTarget = errors.New("original stopped MDS name is still registered")
	errStoppedPolicy = errors.New("original stopped MDS filesystem policy or settled ranks changed")
	errStoppedMember = errors.New("stopped MDS target has unsettled or foreign assigned members")
	errStoppedLaggy  = errors.New("owned MDS standby is laggy or has malformed laggy state")
)

// DecodeStopped strictly decodes one `fs dump` document and compares it
// with want. It is a function of its arguments: it takes no lock, reads no
// filesystem record, roster or container and starts no command, so it can run
// with the owner lock held or not. Docker verification of the surviving
// daemons is not part of it. It refuses up:oneshot-replay. The checks run in
// one pass: each filesystem's membership and, for the owned one, its policy and
// survivors; then the standbys and the attached pools.
func DecodeStopped(data []byte, want StoppedExpectation) (*StoppedState, error) {
	native, decodeErr := DecodeGlobal(data)
	if decodeErr != nil || want.Native == nil || (want.Native.SingleFSOnly && len(*native.Filesystems) != 1) {
		return nil, errors.New("decode stopped MDS global map")
	}
	s := newSeen()
	var scope *Scope
	active := map[int]string{}
	registered := map[string]bool{}
	for _, entry := range *native.Filesystems {
		if err := checkStoppedMDSMembership(s, entry, want); err != nil {
			return nil, err
		}
		if *entry.Map.Name != want.Filesystem {
			continue
		}
		var err error
		if scope, err = stoppedMDSScope(*entry.ID, entry.Map, want); err != nil {
			return nil, err
		}
		if err := collectStoppedMDSSurvivors(*entry.ID, entry.Map, scope, active, registered); err != nil {
			return nil, err
		}
	}
	if scope == nil || scope.Active < 1 || len(active) != scope.Active {
		return nil, errors.New("stopped MDS filesystem has no complete active survivor set")
	}
	if err := collectStoppedMDSStandbys(s, *native.Standbys, want, registered); err != nil {
		return nil, err
	}
	names, f := scopePoolNames(scope.DataPools, want.Pools.Names)
	switch f {
	case poolNone:
	case poolInvalid:
		return nil, errors.New("stopped MDS attached data pools are invalid or duplicated")
	default:
		return nil, errors.New("stopped MDS attached data pool is unavailable")
	}
	scope.PoolNames = names
	return &StoppedState{Scope: scope, Registered: registered}, nil
}

// checkStoppedMDSMembership checks one filesystem entry: a unique identity,
// no row for the stopped target, every assigned GID with a complete info row
// and every info row holding its up slot. A missing sibling row cannot prove
// the target name absent.
func checkStoppedMDSMembership(s seen, entry filesystemEntry, want StoppedExpectation) error {
	if !admitIdentity(s, entry) || entry.Map.Up == nil {
		return errors.New("stopped MDS filesystem entries are incomplete or duplicated")
	}
	switch admitRanks(s, entry.Map, want.TargetName) {
	case faultNone:
		return nil
	case faultForbidden:
		return errStoppedTarget
	case faultRow, faultShape:
		return errors.New("stopped MDS global daemon identity is present or malformed")
	case faultUp:
		return errors.New("global stopped MDS assigned membership is incomplete")
	default:
		return errors.New("global stopped MDS info membership is contradictory")
	}
}

// stoppedMDSScope checks that the owned filesystem keeps its creation identity,
// configured policy and settled ranks, and returns the removal scope. Ranks
// that an earlier reduction of max_mds retired stay listed as stopped.
func stoppedMDSScope(id int64, m *mapFields, want StoppedExpectation) (*Scope, error) {
	if !policyComplete(m, want.Native) || !ranksListed(m) {
		return nil, incomplete(errStoppedPolicy)
	}
	if !checkPolicy(id, m, want.Native, want.Pools.DataPools, want.ActiveMDS, want.StandbyMDS, want.StandbyReplay) || len(*m.Failed) != 0 || len(*m.Damaged) != 0 || !retiredRanksOnly(m) || len(*m.In) != *m.Max || len(*m.Up) != *m.Max {
		return nil, errStoppedPolicy
	}
	scope := &Scope{DataPools: slices.Clone(*m.Data), Active: *m.Max, Standby: *m.Wanted, Joinable: *m.Flags.Joinable, Replay: *m.Flags.Replay, Protected: !want.Native.SingleFSOnly}
	seenIn := map[int]bool{}
	for _, rank := range *m.In {
		if rank < 0 || rank >= *m.Max || seenIn[rank] {
			return nil, errors.New("stopped MDS active rank set is malformed")
		}
		seenIn[rank] = true
	}
	return scope, nil
}

// collectStoppedMDSSurvivors checks the owned filesystem's assigned members:
// each is settled, its own and not laggy, active members hold distinct ranks
// within max_mds and replay members exist only under the replay policy. It
// records them in active and registered.
func collectStoppedMDSSurvivors(id int64, m *mapFields, scope *Scope, active map[int]string, registered map[string]bool) error {
	for _, row := range *m.Info {
		if string(row.Laggy) == "null" {
			return incomplete(errStoppedMember)
		}
		if *row.Join != id || (*row.State != "up:active" && *row.State != "up:standby-replay") || len(row.Laggy) != 0 || registered[*row.Name] {
			return errStoppedMember
		}
		registered[*row.Name] = true
		if *row.State == "up:active" {
			if *row.Rank >= *m.Max || active[*row.Rank] != "" || (*m.Up)["mds_"+strconv.Itoa(*row.Rank)] != *row.GID {
				return errors.New("stopped MDS active rank membership is contradictory")
			}
			active[*row.Rank] = *row.Name
		} else if !scope.Replay || *row.Rank >= *m.Max {
			return errors.New("stopped MDS replay membership is contradictory")
		}
	}
	return nil
}

// collectStoppedMDSStandbys checks the global standby list and records the
// standbys that can join the owned filesystem in registered.
func collectStoppedMDSStandbys(s seen, standbys []Row, want StoppedExpectation, registered map[string]bool) error {
	for _, row := range standbys {
		switch admitRow(s, row, want.TargetName) {
		case faultNone:
		case faultForbidden:
			return errStoppedTarget
		default:
			return errors.New("stopped MDS global standby identity is present or malformed")
		}
		if *row.Rank != -1 || *row.State != "up:standby" {
			return errors.New("stopped MDS global standby identity is present or malformed")
		}
		if *row.Join == want.Native.ID {
			if string(row.Laggy) == "null" {
				return incomplete(errStoppedLaggy)
			}
			if len(row.Laggy) != 0 {
				return errStoppedLaggy
			}
			registered[*row.Name] = true
		}
	}
	return nil
}
