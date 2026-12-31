package expect

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

var bucketBaseline = rgw.BucketIdentity{ZonegroupID: "group", ZoneID: "zone", Name: "invoices", ID: "zone.1", Marker: "zone.1", Owner: "tc-user"}

func usageOf(objects, size, actual uint64) rgw.BucketUsage {
	return rgw.BucketUsage{NumObjects: &objects, SizeBytes: &size, SizeActualBytes: &actual}
}

func bucketSample(id rgw.BucketIdentity, usage map[string]rgw.BucketUsage) rgw.BucketStats {
	return rgw.BucketStats{Identity: id, Usage: usage}
}

func objectsOf(objects, size uint64) BucketAccounting {
	return BucketAccounting{Baseline: bucketBaseline, Category: rgw.BucketCategoryObjects, Objects: objects, SizeBytes: size}
}

func bucketReasons(e BucketAccountingEvaluation) []BucketAccountingMismatchReason {
	var reasons []BucketAccountingMismatchReason
	for _, m := range e.Mismatches {
		reasons = append(reasons, m.Reason)
	}
	return reasons
}

// Only explicit zeros meet an expectation of zero.
func TestBucketAccountingTellsMissingFromZero(t *testing.T) {
	zero := uint64(0)
	for name, c := range map[string]struct {
		usage map[string]rgw.BucketUsage
		want  []BucketAccountingMismatchReason
	}{
		"no usage":        {nil, []BucketAccountingMismatchReason{BucketAccountingMismatchCategory}},
		"other category":  {map[string]rgw.BucketUsage{"rgw.multimeta": usageOf(0, 0, 0)}, []BucketAccountingMismatchReason{BucketAccountingMismatchCategory}},
		"no counters":     {map[string]rgw.BucketUsage{"rgw.main": {}}, []BucketAccountingMismatchReason{BucketAccountingMismatchObjectsMissing, BucketAccountingMismatchSizeMissing}},
		"no size":         {map[string]rgw.BucketUsage{"rgw.main": {NumObjects: &zero, SizeActualBytes: &zero}}, []BucketAccountingMismatchReason{BucketAccountingMismatchSizeMissing}},
		"explicit zeros":  {map[string]rgw.BucketUsage{"rgw.main": usageOf(0, 0, 0)}, nil},
		"leftover object": {map[string]rgw.BucketUsage{"rgw.main": usageOf(1, 7, 4096)}, []BucketAccountingMismatchReason{BucketAccountingMismatchObjects, BucketAccountingMismatchSize}},
	} {
		got, err := objectsOf(0, 0).Evaluate(bucketSample(bucketBaseline, c.usage))
		if err != nil || got.Matched != (c.want == nil) || !slices.Equal(bucketReasons(got), c.want) {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

// The rounded size and another category hold plausible values that must not
// stand in for the selected logical size.
func TestBucketAccountingComparesTheSelectedLogicalSize(t *testing.T) {
	const payload = 4097
	usage := map[string]rgw.BucketUsage{"rgw.main": usageOf(1, payload, 8192), "rgw.multimeta": usageOf(1, payload, payload)}
	if got, err := objectsOf(1, payload).Evaluate(bucketSample(bucketBaseline, usage)); err != nil || !got.Matched {
		t.Fatal(got, err)
	}
	usage["rgw.main"] = usageOf(1, 120, 8192)
	got, err := objectsOf(1, payload).Evaluate(bucketSample(bucketBaseline, usage))
	want := []BucketAccountingMismatch{{Reason: BucketAccountingMismatchSize, Target: "rgw.main", Want: "4097", Observed: "120"}}
	if err != nil || got.Matched || !slices.Equal(got.Mismatches, want) {
		t.Fatal(got, err)
	}
	if text := got.String(); text != "accounting of bucket invoices instance=zone.1 want rgw.main objects=1 size=4097: rgw.main size: want 4097, observed 120" {
		t.Fatal(text)
	}
}

// Equal counters under any other identity are reported as an identity
// difference, and never as a counter change of the original bucket.
func TestBucketAccountingComparesTheWholeIdentity(t *testing.T) {
	for reason, change := range map[BucketAccountingMismatchReason]func(*rgw.BucketIdentity){
		BucketAccountingMismatchRealm:     func(id *rgw.BucketIdentity) { id.RealmID = "realm" },
		BucketAccountingMismatchZonegroup: func(id *rgw.BucketIdentity) { id.ZonegroupID = "other" },
		BucketAccountingMismatchZone:      func(id *rgw.BucketIdentity) { id.ZoneID = "other" },
		BucketAccountingMismatchTenant:    func(id *rgw.BucketIdentity) { id.Tenant = "team" },
		BucketAccountingMismatchBucket:    func(id *rgw.BucketIdentity) { id.Name = "other" },
		BucketAccountingMismatchInstance:  func(id *rgw.BucketIdentity) { id.ID = "zone.2" },
		BucketAccountingMismatchMarker:    func(id *rgw.BucketIdentity) { id.Marker = "zone.2" },
		BucketAccountingMismatchOwner:     func(id *rgw.BucketIdentity) { id.Owner = "RGW11111111111111111" },
	} {
		other := bucketBaseline
		change(&other)
		for _, objects := range []uint64{1, 5} {
			sample := bucketSample(other, map[string]rgw.BucketUsage{"rgw.main": usageOf(objects, 47, 4096)})
			got, err := objectsOf(1, 47).Evaluate(sample)
			if err != nil || got.Matched || got.Usage != nil || got.Observed != other || !slices.Equal(bucketReasons(got), []BucketAccountingMismatchReason{reason}) {
				t.Errorf("%s with %d objects: %v %v", reason, objects, got, err)
			}
			want := objectsOf(1, 47)
			want.Baseline = other
			if got, err := want.Evaluate(sample); err != nil || got.Matched != (objects == 1) {
				t.Errorf("%s against its own baseline: %v %v", reason, got, err)
			}
		}
	}
}

func TestBucketAccountingSeparatesInvalidFromMalformed(t *testing.T) {
	sample := bucketSample(bucketBaseline, map[string]rgw.BucketUsage{"rgw.main": usageOf(0, 0, 0)})
	noCategory := objectsOf(0, 0)
	noCategory.Category = ""
	if _, err := noCategory.Evaluate(sample); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*rgw.BucketIdentity){
		"zonegroup": func(id *rgw.BucketIdentity) { id.ZonegroupID = "" },
		"zone":      func(id *rgw.BucketIdentity) { id.ZoneID = "" },
		"name":      func(id *rgw.BucketIdentity) { id.Name = "" },
		"instance":  func(id *rgw.BucketIdentity) { id.ID = "" },
		"marker":    func(id *rgw.BucketIdentity) { id.Marker = "" },
		"owner":     func(id *rgw.BucketIdentity) { id.Owner = "" },
	} {
		partial := bucketBaseline
		change(&partial)
		want := objectsOf(0, 0)
		want.Baseline = partial
		if _, err := want.Evaluate(sample); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("baseline without %s: %v", name, err)
		}
		if got, err := objectsOf(0, 0).Evaluate(bucketSample(partial, sample.Usage)); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("observation without %s: %v %v", name, got, err)
		}
	}
}

func TestBucketAccountingResultSurvivesMutation(t *testing.T) {
	usage := usageOf(1, 47, 4096)
	sample := bucketSample(bucketBaseline, map[string]rgw.BucketUsage{"rgw.main": usage})
	got, err := objectsOf(1, 47).Evaluate(sample)
	if err != nil {
		t.Fatal(err)
	}
	before := got.String()
	*usage.NumObjects, *usage.SizeBytes, *usage.SizeActualBytes = 9, 9, 9
	delete(sample.Usage, "rgw.main")
	if !got.Matched || *got.Usage.NumObjects != 1 || *got.Usage.SizeBytes != 47 || *got.Usage.SizeActualBytes != 4096 || got.String() != before || !strings.HasSuffix(before, ": match") {
		t.Fatalf("%v %+v", got, got.Usage)
	}
}

func TestBucketAccountingBoundsNativeTextInItsSummary(t *testing.T) {
	observed := bucketBaseline
	observed.Owner = strings.Repeat("o", 65536) + "\nend"
	got, err := objectsOf(1, 1).Evaluate(bucketSample(observed, nil))
	if err != nil || len(got.Mismatches) != 1 || got.Mismatches[0].Observed != observed.Owner {
		t.Fatal("the mismatch lost the whole value", err)
	}
	if text := got.String(); len(text) > 512 || strings.Contains(text, "\n") {
		t.Fatalf("%d bytes: %.600q", len(text), text)
	}
}
