package expect

import (
	"fmt"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// MultisiteMetadataSync requires a secondary named Zone to have caught up
// with its metadata master. Baseline is a trusted successful observation of
// that secondary. It pins the native zone, realm, zonegroup and committed
// period version, regardless of its own progress. Data streams are ignored.
// Check individual bucket properties, retention and enforcement separately.
type MultisiteMetadataSync struct {
	Zone     string
	Baseline multisite.SyncStatus
}

// MultisiteMetadataSyncEvaluation retains independent copies of the inputs.
// Matched means there are no mismatches. Scope and role differences take
// precedence over metadata progress.
type MultisiteMetadataSyncEvaluation struct {
	Expectation MultisiteMetadataSync
	Observed    multisite.SyncStatus
	Mismatches  []MultisiteSyncMismatch
	Matched     bool
}

// String summarizes the secondary and up to eight mismatches.
func (e MultisiteMetadataSyncEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "metadata sync of zone %s want caught-up: ", e.Expectation.Zone)
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one successful SyncStatus, WaitSyncReady result or watch
// payload without I/O. Discard failed reads, failed waits and gaps first.
// An invalid secondary or baseline returns ceph.ErrInvalidRequest. A malformed
// sample returns a separate error. A valid mismatch gives a result, including
// when bootstrap is incomplete or the native comparison lacks a positive
// verdict. The latter alone does not establish backlog.
//
//purpose:observation
func (e MultisiteMetadataSync) Evaluate(observed multisite.SyncStatus) (MultisiteMetadataSyncEvaluation, error) {
	base := e.Baseline
	if e.Zone == "" || e.Zone != base.Zone || base.MetadataMaster {
		return MultisiteMetadataSyncEvaluation{}, fmt.Errorf("%w: metadata sync needs the selected secondary's baseline", ceph.ErrInvalidRequest)
	}
	if err := validateMetadata(base); err != nil {
		return MultisiteMetadataSyncEvaluation{}, fmt.Errorf("%w: invalid metadata baseline: %v", ceph.ErrInvalidRequest, err)
	}
	if err := validateMetadata(observed); err != nil {
		return MultisiteMetadataSyncEvaluation{}, fmt.Errorf("malformed metadata observation: %w", err)
	}
	d := metadataCommit(base).differences(metadataCommit(observed))
	d.zone("destination", e.Zone, base.ZoneID, observed.Zone, observed.ZoneID)
	if observed.MetadataMaster {
		d.compare("metadata", MultisiteSyncMismatchRole, "secondary", "master")
	}
	if len(d) == 0 {
		m := observed.Metadata
		d.compare("metadata", MultisiteSyncMismatchPeriod, observed.PeriodID, m.PeriodID)
		d.compare("metadata", MultisiteSyncMismatchRealmEpoch, observed.RealmEpoch, m.RealmEpoch)
		d.compare("metadata", MultisiteSyncMismatchState, "sync", m.State)
		if m.Shards == 0 {
			d.compare("metadata", MultisiteSyncMismatchShards, ">0", m.Shards)
		}
		d.compare("metadata", MultisiteSyncMismatchIncremental, m.Shards, m.IncrementalShards)
		d.compare("metadata", MultisiteSyncMismatchCaughtUp, true, m.CaughtUp)
	}
	e.Baseline.DataSources = slices.Clone(base.DataSources)
	observed.DataSources = slices.Clone(observed.DataSources)
	return MultisiteMetadataSyncEvaluation{Expectation: e, Observed: observed, Mismatches: d, Matched: len(d) == 0}, nil
}

func metadataCommit(s multisite.SyncStatus) syncCommit {
	return syncCommit{s.RealmID, s.ZonegroupID, s.PeriodID, s.RealmEpoch, s.PeriodEpoch()}
}

func validateMetadata(s multisite.SyncStatus) error {
	if !metadataCommit(s).valid() || s.Zone == "" || s.ZoneID == "" {
		return fmt.Errorf("missing zone or committed period identity")
	}
	m := s.Metadata
	if m.State == "" || s.MetadataMaster != (m.State == "master") {
		return fmt.Errorf("missing metadata state or inconsistent role")
	}
	if m.Shards < 0 || m.IncrementalShards < 0 || m.IncrementalShards > m.Shards {
		return fmt.Errorf("invalid metadata shard counts")
	}
	if !s.MetadataMaster && m.CaughtUp && (m.State != "sync" || m.Shards == 0 || m.IncrementalShards != m.Shards) {
		return fmt.Errorf("metadata caught up before bootstrap")
	}
	return nil
}
