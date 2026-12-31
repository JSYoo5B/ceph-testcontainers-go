package expect

import (
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// MultisiteSyncMismatchReason identifies a field compared by MultisiteMetadataSync
// or MultisiteBucketSync.
type MultisiteSyncMismatchReason string

const (
	// MultisiteSyncMismatchRealm identifies a different realm.
	MultisiteSyncMismatchRealm MultisiteSyncMismatchReason = "realm-id"
	// MultisiteSyncMismatchZonegroup identifies a different zonegroup.
	MultisiteSyncMismatchZonegroup MultisiteSyncMismatchReason = "zonegroup-id"
	// MultisiteSyncMismatchPeriod identifies a different period.
	MultisiteSyncMismatchPeriod MultisiteSyncMismatchReason = "period-id"
	// MultisiteSyncMismatchRealmEpoch identifies a different realm epoch.
	MultisiteSyncMismatchRealmEpoch MultisiteSyncMismatchReason = "realm-epoch"
	// MultisiteSyncMismatchPeriodEpoch identifies a different version of the period.
	MultisiteSyncMismatchPeriodEpoch MultisiteSyncMismatchReason = "period-epoch"
	// MultisiteSyncMismatchZone identifies a different zone name.
	MultisiteSyncMismatchZone MultisiteSyncMismatchReason = "zone"
	// MultisiteSyncMismatchZoneID identifies a different native zone.
	MultisiteSyncMismatchZoneID MultisiteSyncMismatchReason = "zone-id"
	// MultisiteSyncMismatchRole identifies a metadata master in place of a secondary.
	MultisiteSyncMismatchRole MultisiteSyncMismatchReason = "role"
	// MultisiteSyncMismatchTenant identifies a different bucket tenant.
	MultisiteSyncMismatchTenant MultisiteSyncMismatchReason = "tenant"
	// MultisiteSyncMismatchBucket identifies a different bucket name.
	MultisiteSyncMismatchBucket MultisiteSyncMismatchReason = "bucket"
	// MultisiteSyncMismatchInstance identifies a different native bucket instance.
	MultisiteSyncMismatchInstance MultisiteSyncMismatchReason = "bucket-instance"
	// MultisiteSyncMismatchState identifies a different sync phase.
	MultisiteSyncMismatchState MultisiteSyncMismatchReason = "state"
	// MultisiteSyncMismatchShards indicates an empty shard set.
	MultisiteSyncMismatchShards MultisiteSyncMismatchReason = "shards"
	// MultisiteSyncMismatchIncremental indicates incomplete metadata bootstrap.
	MultisiteSyncMismatchIncremental MultisiteSyncMismatchReason = "incremental-shards"
	// MultisiteSyncMismatchBehind identifies an unexpected number of behind shards.
	MultisiteSyncMismatchBehind MultisiteSyncMismatchReason = "behind-shards"
	// MultisiteSyncMismatchCaughtUp identifies a different native catch-up verdict.
	MultisiteSyncMismatchCaughtUp MultisiteSyncMismatchReason = "caught-up"
)

// MultisiteSyncMismatch describes one difference at Target (commit, source,
// destination, metadata or bucket). Want and Observed are the compared values
// as text. A Want of ">0" requires a positive count.
type MultisiteSyncMismatch struct {
	Reason                 MultisiteSyncMismatchReason
	Target, Want, Observed string
}

// String names the target, field and compared values.
func (m MultisiteSyncMismatch) String() string {
	return fmt.Sprintf("%s %s: want %s, observed %s", m.Target, m.Reason, expectfmt.QuoteEmpty(m.Want), expectfmt.QuoteEmpty(m.Observed))
}

type syncDifferences []MultisiteSyncMismatch

func (d *syncDifferences) compare(target string, reason MultisiteSyncMismatchReason, want, got any) {
	if want != got {
		*d = append(*d, MultisiteSyncMismatch{Reason: reason, Target: target, Want: fmt.Sprint(want), Observed: fmt.Sprint(got)})
	}
}

func (d *syncDifferences) zone(target, name, id, observedName, observedID string) {
	d.compare(target, MultisiteSyncMismatchZone, name, observedName)
	d.compare(target, MultisiteSyncMismatchZoneID, id, observedID)
}

type syncCommit struct {
	realm, group, period    string
	realmEpoch, periodEpoch uint64
}

func (c syncCommit) valid() bool {
	return c.realm != "" && c.group != "" && c.period != "" && !strings.HasSuffix(c.period, ":staging") &&
		c.realmEpoch > 0 && c.periodEpoch > 0
}

func (c syncCommit) differences(got syncCommit) syncDifferences {
	var d syncDifferences
	d.compare("commit", MultisiteSyncMismatchRealm, c.realm, got.realm)
	d.compare("commit", MultisiteSyncMismatchZonegroup, c.group, got.group)
	d.compare("commit", MultisiteSyncMismatchPeriod, c.period, got.period)
	d.compare("commit", MultisiteSyncMismatchRealmEpoch, c.realmEpoch, got.realmEpoch)
	d.compare("commit", MultisiteSyncMismatchPeriodEpoch, c.periodEpoch, got.periodEpoch)
	return d
}
