package expect

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

// BucketAccounting states what one rgw.BucketStats observation must account
// for in one category of one bucket instance.
//
// Baseline is the complete identity of the bucket the test selected, taken
// from a BucketStats read before the operation under test. Take it outside
// any polling loop: a baseline refreshed from a later sample would accept a
// bucket recreated under the same name. Every field is compared, and an empty
// realm or tenant matches only an empty one.
//
// Category is the native usage category and is required. Use
// rgw.BucketCategoryObjects for ordinary objects. Objects and SizeBytes are
// always compared, so zero is an expectation of its own that an absent
// category or an omitted counter does not meet. SizeBytes counts logical
// bytes: state the payload length, not the rounded SizeActualBytes.
//
// Accounting is asynchronous, so poll with fresh reads before giving up on a
// mismatch. Equal counters do not prove unchanged content, correct
// authorization or quota enforcement.
type BucketAccounting struct {
	Baseline           rgw.BucketIdentity
	Category           string
	Objects, SizeBytes uint64
}

// BucketAccountingMismatchReason names a difference that BucketAccounting
// found.
type BucketAccountingMismatchReason string

const (
	// BucketAccountingMismatchRealm identifies a different realm.
	BucketAccountingMismatchRealm BucketAccountingMismatchReason = "realm-id"
	// BucketAccountingMismatchZonegroup identifies a different zonegroup.
	BucketAccountingMismatchZonegroup BucketAccountingMismatchReason = "zonegroup-id"
	// BucketAccountingMismatchZone identifies a different zone.
	BucketAccountingMismatchZone BucketAccountingMismatchReason = "zone-id"
	// BucketAccountingMismatchTenant identifies a different tenant.
	BucketAccountingMismatchTenant BucketAccountingMismatchReason = "tenant"
	// BucketAccountingMismatchBucket identifies a different bucket name.
	BucketAccountingMismatchBucket BucketAccountingMismatchReason = "bucket"
	// BucketAccountingMismatchInstance identifies a different native instance.
	BucketAccountingMismatchInstance BucketAccountingMismatchReason = "bucket-instance"
	// BucketAccountingMismatchMarker identifies a different native marker.
	BucketAccountingMismatchMarker BucketAccountingMismatchReason = "marker"
	// BucketAccountingMismatchOwner identifies a different user or account.
	BucketAccountingMismatchOwner BucketAccountingMismatchReason = "owner"
	// BucketAccountingMismatchCategory reports a category absent from the sample.
	BucketAccountingMismatchCategory BucketAccountingMismatchReason = "category-absent"
	// BucketAccountingMismatchObjectsMissing reports an omitted object counter.
	BucketAccountingMismatchObjectsMissing BucketAccountingMismatchReason = "objects-missing"
	// BucketAccountingMismatchSizeMissing reports an omitted logical size.
	BucketAccountingMismatchSizeMissing BucketAccountingMismatchReason = "size-missing"
	// BucketAccountingMismatchObjects reports a different object count.
	BucketAccountingMismatchObjects BucketAccountingMismatchReason = "objects"
	// BucketAccountingMismatchSize reports a different logical size.
	BucketAccountingMismatchSize BucketAccountingMismatchReason = "size"
)

// BucketAccountingMismatch describes one difference at Target, which is
// "identity" or the expected category. Want and Observed are the compared
// values as text. Observed is empty for an absent category or counter.
type BucketAccountingMismatch struct {
	Reason                 BucketAccountingMismatchReason
	Target, Want, Observed string
}

// String names the target, reason and compared values. It quotes unprintable
// native text and cuts long values.
func (m BucketAccountingMismatch) String() string {
	return fmt.Sprintf("%s %s: want %s, observed %s", clip(m.Target), m.Reason, clip(m.Want), clip(m.Observed))
}

// BucketAccountingEvaluation is the result of evaluating one observation.
// Observed is the identity that was read. Usage is a copy of the expected
// category's counters, and nil when the category is absent or the identity
// differs. Identity differences are reported alone, because the counters then
// describe another bucket.
type BucketAccountingEvaluation struct {
	Expectation BucketAccounting
	Observed    rgw.BucketIdentity
	Usage       *rgw.BucketUsage
	Mismatches  []BucketAccountingMismatch
	Matched     bool
}

// String summarizes the expectation and at most eight mismatches.
func (e BucketAccountingEvaluation) String() string {
	var b strings.Builder
	w := e.Expectation
	fmt.Fprintf(&b, "accounting of bucket %s", clip(w.Baseline.Name))
	if w.Baseline.Tenant != "" {
		fmt.Fprintf(&b, " tenant=%s", clip(w.Baseline.Tenant))
	}
	fmt.Fprintf(&b, " instance=%s want %s objects=%d size=%d: ", clip(w.Baseline.ID), clip(w.Category), w.Objects, w.SizeBytes)
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one captured rgw.BucketStats without I/O, stats
// synchronization or retry. An incomplete Baseline or an empty Category is
// ceph.ErrInvalidRequest. An observation without a complete identity is
// malformed and returns another error. A result never shares the
// observation's map or pointers.
//
//purpose:observation
func (e BucketAccounting) Evaluate(observed rgw.BucketStats) (BucketAccountingEvaluation, error) {
	if e.Category == "" {
		return BucketAccountingEvaluation{}, fmt.Errorf("%w: bucket accounting needs a usage category", ceph.ErrInvalidRequest)
	}
	if err := validateBucketIdentity(e.Baseline); err != nil {
		return BucketAccountingEvaluation{}, fmt.Errorf("%w: invalid bucket baseline: %v", ceph.ErrInvalidRequest, err)
	}
	if err := validateBucketIdentity(observed.Identity); err != nil {
		return BucketAccountingEvaluation{}, fmt.Errorf("malformed bucket observation: %w", err)
	}
	result := BucketAccountingEvaluation{Expectation: e, Observed: observed.Identity}
	if e.Baseline != observed.Identity {
		result.Mismatches = bucketIdentityMismatches(e.Baseline, observed.Identity)
		return result, nil
	}
	usage, present := observed.Usage[e.Category]
	if present {
		result.Usage = &rgw.BucketUsage{SizeBytes: clonePointer(usage.SizeBytes), SizeActualBytes: clonePointer(usage.SizeActualBytes), NumObjects: clonePointer(usage.NumObjects)}
		result.counter(BucketAccountingMismatchObjects, BucketAccountingMismatchObjectsMissing, e.Objects, usage.NumObjects)
		result.counter(BucketAccountingMismatchSize, BucketAccountingMismatchSizeMissing, e.SizeBytes, usage.SizeBytes)
	} else {
		result.Mismatches = append(result.Mismatches, BucketAccountingMismatch{Reason: BucketAccountingMismatchCategory, Target: e.Category, Want: e.Category})
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func (e *BucketAccountingEvaluation) counter(differs, missing BucketAccountingMismatchReason, want uint64, got *uint64) {
	mismatch := BucketAccountingMismatch{Reason: differs, Target: e.Expectation.Category, Want: strconv.FormatUint(want, 10)}
	switch {
	case got == nil:
		mismatch.Reason = missing
	case *got == want:
		return
	default:
		mismatch.Observed = strconv.FormatUint(*got, 10)
	}
	e.Mismatches = append(e.Mismatches, mismatch)
}

func bucketIdentityMismatches(want, got rgw.BucketIdentity) []BucketAccountingMismatch {
	var result []BucketAccountingMismatch
	for _, field := range []struct {
		reason    BucketAccountingMismatchReason
		want, got string
	}{
		{BucketAccountingMismatchRealm, want.RealmID, got.RealmID},
		{BucketAccountingMismatchZonegroup, want.ZonegroupID, got.ZonegroupID},
		{BucketAccountingMismatchZone, want.ZoneID, got.ZoneID},
		{BucketAccountingMismatchTenant, want.Tenant, got.Tenant},
		{BucketAccountingMismatchBucket, want.Name, got.Name},
		{BucketAccountingMismatchInstance, want.ID, got.ID},
		{BucketAccountingMismatchMarker, want.Marker, got.Marker},
		{BucketAccountingMismatchOwner, want.Owner, got.Owner},
	} {
		if field.want != field.got {
			result = append(result, BucketAccountingMismatch{Reason: field.reason, Target: "identity", Want: field.want, Observed: field.got})
		}
	}
	return result
}

// validateBucketIdentity requires what every BucketStats read reports. The
// default tenant and an unconfigured realm are legitimately empty.
func validateBucketIdentity(id rgw.BucketIdentity) error {
	if id.ZonegroupID == "" || id.ZoneID == "" || id.Name == "" || id.ID == "" || id.Marker == "" || id.Owner == "" {
		return errors.New("incomplete bucket identity")
	}
	return nil
}

func clonePointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	value := *p
	return &value
}
