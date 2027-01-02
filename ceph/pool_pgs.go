package ceph

import (
	"context"
	"errors"
)

// PoolPGSnapshot contains one pool's reported PGs, bracketed by two native
// OSDMap observations. PoolBefore and PoolAfter reuse PoolState policy fields;
// their names and IDs agree, but policies and OSDMap epochs may differ.
// These reads are not an atomic placement snapshot. PGReady is the native MGR
// flag: false can accompany reports, and true can still accompany unknown PGs.
type PoolPGSnapshot struct {
	FSID                  string
	PoolBefore, PoolAfter PoolState
	// Native OSDMap epochs are unsigned 32-bit values.
	OSDMapEpochBefore, OSDMapEpochAfter uint32
	PGReady                             bool
	PGs                                 []PGState
}

// PGState retains native reported placement and statistics. Up and Acting
// preserve order, empty vectors and repeated missing EC shard slots
// (CRUSH_ITEM_NONE, 2147483647). Primaries are explicit reported values, not
// inferred from the vectors; -1 means no primary. Epochs can be zero or older
// than the OSDMap brackets, and State retains unknown or future native states.
// A reported OSD may have been removed or be outside fixture ownership.
type PGState struct {
	PGID                                        PGID
	State                                       string
	Up, Acting                                  []int
	UpPrimary, ActingPrimary                    int
	ReportedEpoch, MappingEpoch, LastEpochClean uint32
	ReportedSequence                            uint64
	StatsInvalid                                bool
	Stats                                       PGStats
}

// PGStats contains signed native PG counters. Bytes counts logical payload,
// not physical disk allocation; ObjectCopies is separate from logical Objects.
// Reports arrive asynchronously, including when StatsInvalid is false, so
// these counters are not an I/O visibility or redistribution barrier.
type PGStats struct {
	Objects, Bytes, ObjectCopies                      int64
	ObjectsDegraded, ObjectsMisplaced, ObjectsUnfound int64
}

// The decoding failures of a well-formed OSDMap that no later read of the
// same pool can undo. Their texts name no native value.
var (
	errPoolPGForeignMap = errors.New("the native OSDMap belongs to another cluster")
	errPoolPGAbsent     = errors.New("the native OSDMap has no pool with this name: it was removed or renamed")
)

// decodePoolPGOSDMap decodes the pool called name from an osd dump. A valid
// map of another cluster is errPoolPGForeignMap and a valid map without the
// name is errPoolPGAbsent; every other failure is a malformed report.
func decodePoolPGOSDMap(data []byte, fsid, name string) (PoolState, uint32, error) {
	native, decodeErr := boundedOSDMap(data)
	failure := func() (PoolState, uint32, error) {
		return PoolState{}, 0, errors.New("incomplete or invalid native pool PG identity")
	}
	// The existing decoder bounds size/depth, rejects duplicate and aliased
	// known keys (including Unicode folds), and permits unrelated future fields.
	if decodeErr != nil || native.FSID == nil || native.Epoch == nil || native.Pools == nil {
		return failure()
	}
	foreign := *native.FSID != fsid
	if foreign && !foreignFSID(*native.FSID, fsid) {
		return failure()
	}
	seenIDs, seenNames := map[int64]bool{}, map[string]bool{}
	var result PoolState
	found := false
	for _, pool := range *native.Pools {
		if !pool.validIdentity(pool.ID) || seenIDs[*pool.ID] || seenNames[*pool.Name] {
			return failure()
		}
		seenIDs[*pool.ID], seenNames[*pool.Name] = true, true
		if *pool.Name != name {
			continue
		}
		var err error
		result, err = pool.state(pool.ID)
		if err != nil {
			return failure()
		}
		found = true
	}
	switch {
	case foreign:
		return PoolState{}, 0, errPoolPGForeignMap
	case !found:
		return PoolState{}, 0, errPoolPGAbsent
	}
	return result, *native.Epoch, nil
}

// errPoolPGReportLimit refuses a report that Pool.PGs does not decode.
var errPoolPGReportLimit = errors.New("native pool PG reports exceed the 4 MiB limit of Pool.PGs")

// decodePoolPGReports is readPGReports with the document limit of Pool.PGs
// and Pool.WatchPGs. Scrub and PG count waits read larger reports.
func decodePoolPGReports(data []byte, poolID int64) (bool, []PGState, error) {
	if len(data) > 4<<20 {
		return false, nil, errPoolPGReportLimit
	}
	return readPGReports(data, poolID, nil)
}

func readPGReports(data []byte, poolID int64, stamps map[PGID]string) (bool, []PGState, error) {
	var native struct {
		Ready *bool `json:"pg_ready"`
		PGs   *[]struct {
			Stamp            string   `json:"last_deep_scrub_stamp"`
			PGID             *string  `json:"pgid"`
			State            *string  `json:"state"`
			Up               *[]int32 `json:"up"`
			Acting           *[]int32 `json:"acting"`
			UpPrimary        *int32   `json:"up_primary"`
			ActingPrimary    *int32   `json:"acting_primary"`
			ReportedEpoch    *uint32  `json:"reported_epoch"`
			ReportedSequence *uint64  `json:"reported_seq"`
			MappingEpoch     *uint32  `json:"mapping_epoch"`
			LastEpochClean   *uint32  `json:"last_epoch_clean"`
			StatsInvalid     *bool    `json:"stats_invalid"`
			Stats            *struct {
				Objects      *int64 `json:"num_objects"`
				Bytes        *int64 `json:"num_bytes"`
				ObjectCopies *int64 `json:"num_object_copies"`
				Degraded     *int64 `json:"num_objects_degraded"`
				Misplaced    *int64 `json:"num_objects_misplaced"`
				Unfound      *int64 `json:"num_objects_unfound"`
			} `json:"stat_sum"`
		} `json:"pg_stats"`
	}
	failure := func() (bool, []PGState, error) {
		return false, nil, errors.New("incomplete or invalid native pool PG reports")
	}
	if decodeInventory(data, &native) != nil || native.Ready == nil {
		return failure()
	}
	// A successful native query omits pg_stats when the filtered PG set is
	// empty. The strict decoder still rejects an explicit null for this key.
	if native.PGs == nil {
		return *native.Ready, []PGState{}, nil
	}
	result := make([]PGState, 0, len(*native.PGs))
	seen := make(map[string]bool, len(*native.PGs))
	for _, pg := range *native.PGs {
		if pg.PGID == nil || !poolPGIdentity(*pg.PGID, poolID) || seen[*pg.PGID] || pg.State == nil || *pg.State == "" || pg.Up == nil || pg.Acting == nil || pg.UpPrimary == nil || pg.ActingPrimary == nil || pg.ReportedEpoch == nil || pg.ReportedSequence == nil || pg.MappingEpoch == nil || pg.LastEpochClean == nil || pg.StatsInvalid == nil || pg.Stats == nil {
			return failure()
		}
		s := pg.Stats
		if s.Objects == nil || s.Bytes == nil || s.ObjectCopies == nil || s.Degraded == nil || s.Misplaced == nil || s.Unfound == nil {
			return failure()
		}
		seen[*pg.PGID] = true
		if stamps != nil {
			stamps[PGID(*pg.PGID)] = pg.Stamp
		}
		up, acting := make([]int, len(*pg.Up)), make([]int, len(*pg.Acting))
		for i, id := range *pg.Up {
			up[i] = int(id)
		}
		for i, id := range *pg.Acting {
			acting[i] = int(id)
		}
		result = append(result, PGState{PGID: PGID(*pg.PGID), State: *pg.State, Up: up, Acting: acting,
			UpPrimary: int(*pg.UpPrimary), ActingPrimary: int(*pg.ActingPrimary), ReportedEpoch: *pg.ReportedEpoch,
			ReportedSequence: *pg.ReportedSequence, MappingEpoch: *pg.MappingEpoch, LastEpochClean: *pg.LastEpochClean, StatsInvalid: *pg.StatsInvalid,
			Stats: PGStats{Objects: *s.Objects, Bytes: *s.Bytes, ObjectCopies: *s.ObjectCopies,
				ObjectsDegraded: *s.Degraded, ObjectsMisplaced: *s.Misplaced, ObjectsUnfound: *s.Unfound}})
	}
	return *native.Ready, result, nil
}

// poolPGIdentity reports whether value is a PG of poolID in the canonical
// form that Ceph reports.
func poolPGIdentity(value string, poolID int64) bool {
	pool, _, canonical, err := parsePGID(value)
	return err == nil && poolID >= 0 && pool == poolID && string(canonical) == value
}

// The OSDMap can reach a count before the manager reports the new PGs. Until
// the reported set matches too, WaitForClean could still pass on the old set.
func (pc poolCatalog) reportedPGs(ctx context.Context, pool PoolState) (int, error) {
	data, err := pc.conn.ceph(ctx, "pg", "ls-by-pool", pool.Name, "--format", "json")
	if err != nil {
		return 0, err
	}
	_, pgs, err := readPGReports(data, pool.ID, nil)
	if err != nil {
		return 0, errors.New("decode native pool PG reports")
	}
	return len(pgs), nil
}

func poolPGCountReached(pool PoolState, pgNum int) bool {
	for _, value := range []int{pool.PGNum, pool.PGNumTarget, pool.PGNumPending, pool.PGPlacementNum, pool.PGPlacementNumTarget} {
		if value != pgNum {
			return false
		}
	}
	return true
}

// The native default mon_max_pool_pg_num is 65536; larger values need a
// configuration change this fixture does not make implicitly.
func validatePoolPGCount(pgNum int) error {
	if pgNum < 1 || pgNum > 65536 {
		return invalid(errors.New("pool PG count must be between 1 and 65536"))
	}
	return nil
}
