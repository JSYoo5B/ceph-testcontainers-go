package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

)

// InconsistentObject is one object reported by the last deep scrub of a PG.
// Errors are object-level native error names and UnionShardErrors combine the
// per-shard names, such as read_error or data_digest_mismatch.
type InconsistentObject struct {
	Name, Namespace  string
	Errors           []string
	UnionShardErrors []string
	Shards           []InconsistentShard
}

// InconsistentShard retains one native shard report. Shard is -1 for
// replicated pools.
type InconsistentShard struct {
	OSD, Shard int
	Primary    bool
	Errors     []string
}

const scrubStampLayout = "2006-01-02T15:04:05.999999-0700"

// pgIDGrammar is the input grammar of every PG ID: decimal pool digits, a
// dot and lowercase hexadecimal PG number digits. Leading zeros are allowed
// on input; Ceph reports only the canonical form without them.
var pgIDGrammar = regexp.MustCompile(`^[0-9]+\.[0-9a-f]+$`)

// parsePGID is the one PG ID parser. It accepts the grammar and returns the
// native pool ID, the PG number and the canonical form "<pool>.<hex>" that
// Ceph reports. A pool ID beyond int64 or a PG number beyond 32 bits names no
// PG Ceph can have and is refused. The refusal matches ErrInvalidRequest.
func parsePGID(s string) (pool int64, seed uint32, canonical PGID, err error) {
	refusal := invalid(fmt.Errorf("invalid native PG ID %q: want <pool>.<hex>, such as 1.0 or 3.1f", s))
	if !pgIDGrammar.MatchString(s) {
		return 0, 0, "", refusal
	}
	poolText, seedText, _ := strings.Cut(s, ".")
	pool, poolErr := strconv.ParseInt(poolText, 10, 64)
	ps, seedErr := strconv.ParseUint(seedText, 16, 32)
	if poolErr != nil || seedErr != nil {
		return 0, 0, "", refusal
	}
	return pool, uint32(ps), PGID(strconv.FormatInt(pool, 10) + "." + strconv.FormatUint(ps, 16)), nil
}

// canonicalPGID returns the canonical form of pgid, or the parser's refusal.
func canonicalPGID(pgid PGID) (PGID, error) {
	_, _, canonical, err := parsePGID(string(pgid))
	return canonical, err
}

// PGID identifies one placement group as "<pool>.<hex>": the decimal native
// pool ID, a dot and the lowercase hexadecimal PG number, for example "1.0" or
// "3.1f". Pool.PGs reports PGs with this type, so a reported PG passes straight
// to DeepScrubPG, RepairPG and PGInconsistencies. An untyped string constant
// converts to PGID without validation, so these methods check the grammar
// again, refuse an invalid value and use the canonical form of a valid one;
// ParsePGID checks it up front.
type PGID string

// ParsePGID returns s as a PGID when it matches the grammar "<pool>.<hex>",
// which is what DeepScrubPG, RepairPG, PGInconsistencies and
// Pool.OverridePGPrimary accept. Leading zeros are accepted, and the result
// is the canonical form Ceph reports without them: ParsePGID("01.00") returns
// "1.0", so a later operation and a comparison with Pool.PGs find the PG. A
// pool ID beyond int64 or a PG number beyond 32 bits is refused. Otherwise it
// returns an error that matches ErrInvalidRequest and the zero PGID.
//
//purpose:observation
func ParsePGID(s string) (PGID, error) {
	_, _, canonical, err := parsePGID(s)
	if err != nil {
		return "", err
	}
	return canonical, nil
}

// String returns the native PG ID.
func (p PGID) String() string { return string(p) }

// DeepScrubPG requests a native deep scrub of one PG and waits until the PG
// reports a deep-scrub stamp newer than before the request. Inconsistencies
// are reported, not repaired. An unavailable primary can delay completion
// until the deadline; a removed pool, a PG that the pool no longer has and a
// terminated cluster end the wait at once. The noscrub and nodeep-scrub flags restrict scheduled
// scrubs but allow this explicit request.
//
// fault.InjectObjectDataError creates a damaged replica to observe with
// DeepScrubPG, Observer.PGInconsistencies and RepairPG; ceph osd map <pool>
// <object> --format json reports an object's PG and acting set.
//
//purpose:condition,observation
func (c *Container) DeepScrubPG(ctx context.Context, pgid PGID) error {
	_, err := c.scrubPG(ctx, pgid, "deep-scrub")
	return err
}

// RepairPG requests a native repair of one PG and waits until the PG reports a
// newer deep-scrub stamp and has finished repairing; it returns an error if the
// PG is still inconsistent then. Repair rewrites bad
// replicas from an authoritative copy; it cannot recover an object without
// one, and the wait then ends with the PG still inconsistent. It ends at once
// where DeepScrubPG does.
//
//purpose:condition,observation
func (c *Container) RepairPG(ctx context.Context, pgid PGID) error {
	state, err := c.scrubPG(ctx, pgid, "repair")
	if err == nil && strings.Contains(state, "inconsistent") {
		return fmt.Errorf("PG %s is still %s after repair", pgid, state)
	}
	return err
}

func (c *Container) scrubPG(ctx context.Context, pgid PGID, operation string) (string, error) {
	pgid, err := canonicalPGID(pgid)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.lockTopology(ctx); err != nil {
		return "", err
	}
	before, _, err := c.pgScrubReport(ctx, pgid)
	if err == nil {
		_, err = c.conn().ceph(ctx, "pg", operation, string(pgid))
	}
	c.mu.Unlock()
	if err != nil {
		return "", err
	}
	var state string
	err = c.lockedPoll(ctx, func(ctx context.Context) (bool, error, error) {
		stamp, current, err := c.pgScrubReport(ctx, pgid)
		switch {
		case errors.Is(err, errPGNotReported):
			// The pool can have this PG, so the report is incomplete.
			return false, err, nil
		case errors.Is(err, ErrInvalidRequest):
			return false, nil, err
		case err != nil:
			return false, err, nil
		}
		state = current
		// Repair reports its deep scrub stamp before clearing the state.
		states := strings.Split(current, "+")
		return stamp.After(before) && !slices.Contains(states, "repair") && !slices.Contains(states, "scrubbing"), nil, nil
	})
	return state, err
}

// errPGNotReported marks the refusal of a PG that the pool can have but the
// manager's report lacks, as it can for a while after a manager failover.
var errPGNotReported = errors.New("the report lacks a PG of the pool")

// pgScrubReport reads the deep-scrub stamp and the state of pgid. It refuses
// a PG without a pool, one beyond the pool's PG count, and, marked with
// errPGNotReported, one that is not reported. The caller holds c.mu. The PG's
// pool is resolved by its native ID each time.
func (c *Container) pgScrubReport(ctx context.Context, pgid PGID) (time.Time, string, error) {
	if err := c.poolPolicyReady(); err != nil {
		return time.Time{}, "", err
	}
	poolID, seed, _, err := parsePGID(string(pgid))
	if err != nil {
		return time.Time{}, "", err
	}
	pools, err := poolCatalog{c.conn()}.states(ctx)
	if err != nil {
		return time.Time{}, "", err
	}
	name, count := "", 0
	for _, pool := range pools {
		if pool.ID == poolID {
			name, count = pool.Name, pool.PGNum
		}
	}
	if name == "" {
		return time.Time{}, "", invalid(fmt.Errorf("pool of PG %s does not exist", pgid))
	}
	data, err := c.conn().ceph(ctx, "pg", "ls-by-pool", name, "--format", "json")
	if err != nil {
		return time.Time{}, "", err
	}
	stamps := make(map[PGID]string)
	_, reports, err := readPGReports(data, poolID, stamps)
	if err != nil {
		return time.Time{}, "", err
	}
	for _, pg := range reports {
		if pg.PGID != pgid {
			continue
		}
		stamp, err := time.Parse(scrubStampLayout, stamps[pgid])
		if err != nil || pg.State == "" {
			return time.Time{}, "", fmt.Errorf("PG %s has no valid native deep-scrub report", pgid)
		}
		return stamp, pg.State, nil
	}
	missing := invalid(fmt.Errorf("PG %s is not reported", pgid))
	if int64(seed) < int64(count) {
		missing = errors.Join(missing, errPGNotReported)
	}
	return time.Time{}, "", missing
}

func decodeInconsistentObjects(data []byte) ([]InconsistentObject, error) {
	var native struct {
		Inconsistents *[]struct {
			Object struct {
				Name      *string `json:"name"`
				Namespace string  `json:"nspace"`
			} `json:"object"`
			Errors      []string `json:"errors"`
			UnionErrors []string `json:"union_shard_errors"`
			Shards      []struct {
				OSD     *int     `json:"osd"`
				Shard   *int     `json:"shard"`
				Primary bool     `json:"primary"`
				Errors  []string `json:"errors"`
			} `json:"shards"`
		} `json:"inconsistents"`
	}
	if err := json.Unmarshal(data, &native); err != nil || native.Inconsistents == nil {
		return nil, errors.New("decode native inconsistent objects")
	}
	result := make([]InconsistentObject, 0, len(*native.Inconsistents))
	for _, item := range *native.Inconsistents {
		if item.Object.Name == nil {
			return nil, errors.New("native inconsistent object has no name")
		}
		object := InconsistentObject{Name: *item.Object.Name, Namespace: item.Object.Namespace,
			Errors: slices.Clone(item.Errors), UnionShardErrors: slices.Clone(item.UnionErrors)}
		for _, shard := range item.Shards {
			if shard.OSD == nil {
				return nil, errors.New("native inconsistent shard has no OSD")
			}
			number := -1
			if shard.Shard != nil {
				number = *shard.Shard
			}
			object.Shards = append(object.Shards, InconsistentShard{OSD: *shard.OSD, Shard: number, Primary: shard.Primary, Errors: slices.Clone(shard.Errors)})
		}
		result = append(result, object)
	}
	return result, nil
}
