package expect

import (
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// MultisiteBucketSyncState selects a condition of an incremental bucket checkpoint.
type MultisiteBucketSyncState string

const (
	// MultisiteBucketSyncCaughtUp requires a positive native verdict and no lag.
	MultisiteBucketSyncCaughtUp MultisiteBucketSyncState = "caught-up"
	// MultisiteBucketSyncBehind requires at least one shard behind and no catch-up verdict.
	MultisiteBucketSyncBehind MultisiteBucketSyncState = "behind"
)

// MultisiteBucketSync checks the bucket pair received by Zone from Source.
// Both zone names must match the direction of Baseline, a trusted successful
// read that pins the realm, zonegroup, committed period version, both zone IDs
// and both bucket tenant, name and instance tuples. The buckets can have the
// same or different names. State selects the required progress.
//
// RGW combines matching comparisons and counts the union of behind shards.
// A match proves neither unchanged policy nor a particular pipe, filter or
// replicated payload.
type MultisiteBucketSync struct {
	Zone, Source string
	Baseline     multisite.BucketSyncStatus
	State        MultisiteBucketSyncState
}

// MultisiteBucketSyncEvaluation retains copies of the inputs. Matched means
// there are no mismatches. Identity differences take precedence over progress.
type MultisiteBucketSyncEvaluation struct {
	Expectation MultisiteBucketSync
	Observed    multisite.BucketSyncStatus
	Mismatches  []MultisiteSyncMismatch
	Matched     bool
}

// String summarizes the direction, condition and up to eight mismatches.
func (e MultisiteBucketSyncEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "bucket sync of zone %s from %s want %s: ", e.Expectation.Zone, e.Expectation.Source, e.Expectation.State)
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one successful BucketSyncStatus, WaitBucketSyncReady result
// or watch payload without I/O. Discard failed reads, failed waits and gaps
// first. An invalid direction, baseline or state returns ceph.ErrInvalidRequest.
// A malformed observation returns a separate error. A valid mismatch gives a
// result, including when a native source error coexists with lag.
//
//purpose:observation
func (e MultisiteBucketSync) Evaluate(observed multisite.BucketSyncStatus) (MultisiteBucketSyncEvaluation, error) {
	base := e.Baseline
	if e.Zone != base.Zone || e.Source != base.SourceZone || (e.State != MultisiteBucketSyncCaughtUp && e.State != MultisiteBucketSyncBehind) {
		return MultisiteBucketSyncEvaluation{}, fmt.Errorf("%w: bucket sync needs the baseline direction and a known state", ceph.ErrInvalidRequest)
	}
	if err := validateBucketSync(base); err != nil {
		return MultisiteBucketSyncEvaluation{}, fmt.Errorf("%w: invalid bucket baseline: %v", ceph.ErrInvalidRequest, err)
	}
	if err := validateBucketSync(observed); err != nil {
		return MultisiteBucketSyncEvaluation{}, fmt.Errorf("malformed bucket observation: %w", err)
	}
	d := bucketCommit(base).differences(bucketCommit(observed))
	d.zone("source", e.Source, base.SourceZoneID, observed.SourceZone, observed.SourceZoneID)
	d.zone("destination", e.Zone, base.ZoneID, observed.Zone, observed.ZoneID)
	d.bucket("source", base.SourceBucket, observed.SourceBucket)
	d.bucket("destination", base.DestinationBucket, observed.DestinationBucket)
	if len(d) == 0 {
		d.compare("bucket", MultisiteSyncMismatchState, "incremental", observed.State)
		if observed.Shards == 0 {
			d.compare("bucket", MultisiteSyncMismatchShards, ">0", observed.Shards)
		}
		caught := e.State == MultisiteBucketSyncCaughtUp
		if caught {
			d.compare("bucket", MultisiteSyncMismatchBehind, 0, observed.BehindShards)
		} else if observed.BehindShards == 0 {
			d.compare("bucket", MultisiteSyncMismatchBehind, ">0", observed.BehindShards)
		}
		d.compare("bucket", MultisiteSyncMismatchCaughtUp, caught, observed.CaughtUp)
	}
	return MultisiteBucketSyncEvaluation{Expectation: e, Observed: observed, Mismatches: d, Matched: len(d) == 0}, nil
}

func (d *syncDifferences) bucket(target string, want, got multisite.SyncBucketIdentity) {
	d.compare(target, MultisiteSyncMismatchTenant, want.Tenant, got.Tenant)
	d.compare(target, MultisiteSyncMismatchBucket, want.Name, got.Name)
	d.compare(target, MultisiteSyncMismatchInstance, want.ID, got.ID)
}

func bucketCommit(s multisite.BucketSyncStatus) syncCommit {
	return syncCommit{s.RealmID, s.ZonegroupID, s.PeriodID, s.RealmEpoch, s.PeriodEpoch()}
}

func validateBucketSync(s multisite.BucketSyncStatus) error {
	if !bucketCommit(s).valid() || s.Zone == "" || s.ZoneID == "" || s.SourceZone == "" || s.SourceZoneID == "" ||
		s.SourceZone == s.Zone || s.SourceZoneID == s.ZoneID {
		return fmt.Errorf("missing committed period or distinct zone identities")
	}
	if s.SourceBucket.Name == "" || s.SourceBucket.ID == "" || s.DestinationBucket.Name == "" || s.DestinationBucket.ID == "" {
		return fmt.Errorf("missing bucket name or instance")
	}
	switch s.State {
	case "incremental", "init", "full", "stopped", "disabled_or_no_sources", "error":
	default:
		return fmt.Errorf("missing or unknown bucket sync state")
	}
	if s.Shards < 0 || s.BehindShards < 0 || s.BehindShards > s.Shards {
		return fmt.Errorf("invalid bucket shard counts")
	}
	if s.CaughtUp && (s.State != "incremental" || s.Shards == 0 || s.BehindShards != 0) {
		return fmt.Errorf("bucket caught up against its own state or counts")
	}
	return nil
}
