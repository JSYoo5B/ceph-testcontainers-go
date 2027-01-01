package mdsmap

import (
	"errors"
	"slices"
)

// ColdExpectation is every value the cold-start decoder compares the
// native global map with; the decoder keeps no reference to their source.
type ColdExpectation struct {
	// Filesystem is the configured name of the owned filesystem.
	Filesystem string
	// ReservedName is the name the first MDS would take, which must be absent.
	ReservedName string
	// Native is the identity captured at creation; it must not be nil.
	Native *Native
	// DataPools are the data pool IDs attached when the filesystem was created.
	DataPools []int64
}

// DecodeCold strictly decodes one `fs dump` document and checks that the
// owned filesystem still has no rank, no worker and no assigned member and that
// no standby can join it. Every other filesystem must have a consistent rank
// membership without the reserved name. It is a function of its arguments: it
// takes no lock, reads no filesystem record, roster or container and starts no
// command. It refuses up:oneshot-replay.
func DecodeCold(data []byte, want ColdExpectation) error {
	native, decodeErr := DecodeGlobal(data)
	if decodeErr != nil || want.Native == nil || (want.Native.SingleFSOnly && len(*native.Filesystems) != 1) {
		return errors.New("decode cold MDS map")
	}
	s := newSeen()
	found := 0
	for _, entry := range *native.Filesystems {
		if !admitIdentity(s, entry) {
			return errors.New("cold filesystem map entries are incomplete or duplicated")
		}
		m := entry.Map
		if *m.Name != want.Filesystem {
			switch admitRanks(s, m, want.ReservedName) {
			case faultNone:
				continue
			case faultForbidden:
				return errColdReserved
			}
			return incomplete(errColdReserved)
		}
		found++
		if !policyComplete(m, want.Native) {
			return incomplete(errColdPolicy)
		}
		if !checkPolicy(*entry.ID, m, want.Native, want.DataPools, 1, 0, false) {
			return errColdPolicy
		}
		if !ranksListed(m) {
			return incomplete(errColdRank)
		}
		if len(*m.Info) != 0 || len(*m.Up) != 0 || len(*m.In) != 0 || len(*m.Failed) != 0 || len(*m.Damaged) != 0 || len(*m.Stopped) != 0 {
			return errColdRank
		}
	}
	if found != 1 {
		return errColdAbsent
	}
	for _, row := range *native.Standbys {
		f := admitRow(s, row, want.ReservedName)
		if f == faultForbidden {
			return errColdStandbyName
		}
		if f != faultNone || *row.Rank != -1 || *row.State != "up:standby" {
			return incomplete(errColdStandbyName)
		}
		if foreignStandbyCanJoin(s, row, want.Native.ID) {
			return errColdStandby
		}
	}
	return nil
}

// The refusals of a complete map.
var (
	errColdReserved    = errors.New("foreign MDS map is incomplete or conflicts with initial identity")
	errColdPolicy      = errors.New("original cold filesystem policy or identity changed")
	errColdRank        = errors.New("cold filesystem already has MDS rank or worker state")
	errColdAbsent      = errors.New("original cold filesystem map is absent")
	errColdStandbyName = errors.New("native standby map is incomplete or conflicting")
	errColdStandby     = errors.New("foreign standby can join the cold filesystem")
)

// incomplete is the error of a map that does not establish refusal because it
// is incomplete or contradicts itself. It has the same text.
func incomplete(refusal error) error { return errors.New(refusal.Error()) }

// IsRefusal reports whether err refuses a complete map that shows a changed
// or foreign filesystem or daemon. A map that does not decode, is incomplete or
// contradicts itself is no refusal.
func IsRefusal(err error) bool {
	return slices.Contains([]error{
		errColdReserved, errColdPolicy, errColdRank, errColdAbsent, errColdStandbyName, errColdStandby,
		errStoppedTarget, errStoppedPolicy, errStoppedMember, errStoppedLaggy,
		errReplacementReserved, errReplacementPolicy, errReplacementAbsent, errReplacementRank, errReplacementMember,
		errReplacementState, errReservedName, errReplacementStandby,
	}, err)
}
