package ceph

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// chainOwnerFake is a small lease owner: it returns what the test gives it and
// can end the context while answering.
type chainOwnerFake struct {
	ev       osdChainEvidence
	err      error
	asked    []string
	endsCtx  context.CancelFunc
	answered bool
}

func (f *chainOwnerFake) chainEvidence(_ context.Context, lease string) (osdChainEvidence, error) {
	f.asked = append(f.asked, lease)
	f.answered = true
	if f.endsCtx != nil {
		f.endsCtx()
	}
	return f.ev, f.err
}

// quietChain is the evidence of a fully stopped, closed and scanned chain.
func quietChain(lease string, d osdBlockDevice) osdChainEvidence {
	return osdChainEvidence{lease: lease, device: d, daemonStopped: osdChainYes, borrowsClosed: osdChainYes, scanComplete: osdChainYes}
}

func judgeWith(t *testing.T, s *osdDeviceClaims, lease string, d osdBlockDevice, ev osdChainEvidence, evErr error) osdChainVerdict {
	t.Helper()
	return judgeChainRelease(s.exclusionOf(lease, d), ev, evErr, lease, d)
}

func TestJudgeChainReleaseIsClearOnlyWithBothReceipts(t *testing.T) {
	d := claimDevice("a", 1)
	var s osdDeviceClaims
	v := judgeWith(t, &s, "lease-a", d, quietChain("lease-a", d), nil)
	if v.outcome != osdChainClear {
		t.Fatalf("both receipts present: %+v", v)
	}
	if (osdChainVerdict{}).outcome != osdChainRetainUnknown {
		t.Fatal("the zero verdict does not retain")
	}
}

func TestJudgeChainReleaseHeldClaimRetainsWhateverTheOwnerSays(t *testing.T) {
	d := claimDevice("a", 1)
	for name, other := range map[string]struct {
		lease string
		d     osdBlockDevice
	}{
		"same lease":     {"lease-a", claimDevice("z", 9)},
		"same node":      {"lease-z", claimDevice("a", 9)},
		"same major:min": {"lease-z", claimDevice("z", 1)},
	} {
		t.Run(name, func(t *testing.T) {
			var s osdDeviceClaims
			mustClaim(t, &s, 4, other.lease, other.d)
			v := judgeWith(t, &s, "lease-a", d, quietChain("lease-a", d), nil)
			if v.outcome != osdChainRetainClaim || !strings.Contains(v.detail, "osd.4") {
				t.Fatalf("verdict %+v", v)
			}
			// A claim wins over an owner failure too: it is reported as a claim.
			if v := judgeWith(t, &s, "lease-a", d, osdChainEvidence{}, errors.New("scan failed")); v.outcome != osdChainRetainClaim {
				t.Fatalf("verdict with owner error %+v", v)
			}
		})
	}
	t.Run("unrelated claim does not retain", func(t *testing.T) {
		var s osdDeviceClaims
		mustClaim(t, &s, 4, "lease-z", claimDevice("z", 9))
		if v := judgeWith(t, &s, "lease-a", d, quietChain("lease-a", d), nil); v.outcome != osdChainClear {
			t.Fatalf("verdict %+v", v)
		}
	})
}

// A claim is dropped only on container evidence, and only that drop turns the
// cluster receipt clear. Owner evidence alone cannot.
func TestJudgeChainReleaseFollowsTheClaimTablesOwnRules(t *testing.T) {
	d := claimDevice("a", 1)
	var s osdDeviceClaims
	creation := mustClaim(t, &s, 0, "lease-a", d)
	creation.Store(true) // creation attempted
	if s.release(0, false) {
		t.Fatal("attempted claim dropped without container evidence")
	}
	if v := judgeWith(t, &s, "lease-a", d, quietChain("lease-a", d), nil); v.outcome != osdChainRetainClaim {
		t.Fatalf("attempted claim, quiet owner: %+v", v)
	}
	if !s.release(0, true) {
		t.Fatal("confirmed removal did not drop the claim")
	}
	if v := judgeWith(t, &s, "lease-a", d, quietChain("lease-a", d), nil); v.outcome != osdChainClear {
		t.Fatalf("dropped claim, quiet owner: %+v", v)
	}
	// The cluster receipt alone is not clearance.
	if v := judgeWith(t, &s, "lease-a", d, osdChainEvidence{}, nil); v.outcome != osdChainRetainIdentity {
		t.Fatalf("dropped claim, empty evidence: %+v", v)
	}
}

func TestJudgeChainReleaseOwnerEvidenceTable(t *testing.T) {
	d := claimDevice("a", 1)
	other := func(f func(*osdChainEvidence)) osdChainEvidence {
		ev := quietChain("lease-a", d)
		f(&ev)
		return ev
	}
	for name, tc := range map[string]struct {
		ev   osdChainEvidence
		err  error
		want osdChainOutcome
	}{
		"owner error":               {quietChain("lease-a", d), errors.New("proc unreadable"), osdChainRetainUnknown},
		"zero evidence":             {osdChainEvidence{}, nil, osdChainRetainIdentity},
		"identity only":             {osdChainEvidence{lease: "lease-a", device: d}, nil, osdChainRetainUnknown},
		"other lease":               {other(func(e *osdChainEvidence) { e.lease = "lease-b" }), nil, osdChainRetainIdentity},
		"other node":                {other(func(e *osdChainEvidence) { e.device = claimDevice("b", 1) }), nil, osdChainRetainIdentity},
		"other minor":               {other(func(e *osdChainEvidence) { e.device.minor = 2 }), nil, osdChainRetainIdentity},
		"other size":                {other(func(e *osdChainEvidence) { e.device.sizeBytes += 512 }), nil, osdChainRetainIdentity},
		"daemon running":            {other(func(e *osdChainEvidence) { e.daemonStopped = osdChainNo }), nil, osdChainRetainBusy},
		"daemon unknown":            {other(func(e *osdChainEvidence) { e.daemonStopped = osdChainUnknown }), nil, osdChainRetainUnknown},
		"borrow open":               {other(func(e *osdChainEvidence) { e.borrowsClosed = osdChainNo }), nil, osdChainRetainBusy},
		"borrow unknown":            {other(func(e *osdChainEvidence) { e.borrowsClosed = osdChainUnknown }), nil, osdChainRetainUnknown},
		"scan incomplete":           {other(func(e *osdChainEvidence) { e.scanComplete = osdChainNo }), nil, osdChainRetainUnknown},
		"scan unknown":              {other(func(e *osdChainEvidence) { e.scanComplete = osdChainUnknown }), nil, osdChainRetainUnknown},
		"scan incomplete, no users": {other(func(e *osdChainEvidence) { e.scanComplete, e.openers = osdChainNo, 0 }), nil, osdChainRetainUnknown},
		"opener found":              {other(func(e *osdChainEvidence) { e.openers = 1 }), nil, osdChainRetainBusy},
		"negative opener count":     {other(func(e *osdChainEvidence) { e.openers = -1 }), nil, osdChainRetainUnknown},
		"invalid value outside":     {other(func(e *osdChainEvidence) { e.daemonStopped = osdChainFact(9) }), nil, osdChainRetainUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			var s osdDeviceClaims
			v := judgeWith(t, &s, "lease-a", d, tc.ev, tc.err)
			if v.outcome != tc.want || v.outcome == osdChainClear || v.detail == "" {
				t.Fatalf("verdict %+v, want outcome %d retained", v, tc.want)
			}
		})
	}
}

func TestJudgeChainReleaseRefusesInadmissibleInputsAndMismatchedReceipts(t *testing.T) {
	d := claimDevice("a", 1)
	var s osdDeviceClaims
	good := quietChain("lease-a", d)
	for name, v := range map[string]osdChainVerdict{
		"bad lease":        judgeChainRelease(s.exclusionOf("a b", d), good, nil, "a b", d),
		"bad device":       judgeChainRelease(s.exclusionOf("lease-a", osdBlockDevice{}), good, nil, "lease-a", osdBlockDevice{}),
		"receipt lease":    judgeChainRelease(s.exclusionOf("lease-b", d), good, nil, "lease-a", d),
		"receipt device":   judgeChainRelease(s.exclusionOf("lease-a", claimDevice("b", 2)), good, nil, "lease-a", d),
		"zero receipt":     judgeChainRelease(osdClusterExclusion{}, good, nil, "lease-a", d),
		"stale held false": judgeChainRelease(osdClusterExclusion{lease: "lease-a", device: claimDevice("b", 2)}, good, nil, "lease-a", d),
	} {
		if v.outcome != osdChainRetainUnknown {
			t.Errorf("%s: %+v", name, v)
		}
	}
}

func TestExclusionOfReadsWithoutChangingTheTable(t *testing.T) {
	var s osdDeviceClaims
	mustClaim(t, &s, 1, "lease-a", claimDevice("a", 1))
	mustClaim(t, &s, 2, "lease-b", claimDevice("b", 2))
	before := map[int]osdDeviceClaimInfo{}
	for _, id := range s.osds() {
		before[id], _ = s.claimOf(id)
	}
	for i := 0; i < 2; i++ {
		_ = s.exclusionOf("lease-a", claimDevice("a", 1))
		_ = s.exclusionOf("lease-q", claimDevice("q", 7))
	}
	for id, want := range before {
		if got, _ := s.claimOf(id); got != want {
			t.Fatalf("osd.%d changed: %+v -> %+v", id, want, got)
		}
	}
	if s.count() != 2 {
		t.Fatalf("count %d", s.count())
	}
	if ex := s.exclusionOf("lease-q", claimDevice("q", 7)); ex.held {
		t.Fatalf("unrelated device reported held: %+v", ex)
	}
	var empty osdDeviceClaims
	if ex := empty.exclusionOf("lease-a", claimDevice("a", 1)); ex.held || empty.records != nil {
		t.Fatalf("empty table: %+v records %v", ex, empty.records)
	}
}

func TestCollectChainEvidence(t *testing.T) {
	d := claimDevice("a", 1)
	t.Run("returns the owner's copy and asks for the given lease", func(t *testing.T) {
		f := &chainOwnerFake{ev: quietChain("lease-a", d)}
		ev, err := collectChainEvidence(t.Context(), f.chainEvidence, "lease-a")
		if err != nil || ev != f.ev || !slices.Equal(f.asked, []string{"lease-a"}) {
			t.Fatalf("ev %+v err %v asked %v", ev, err, f.asked)
		}
	})
	t.Run("nil owner", func(t *testing.T) {
		if _, err := collectChainEvidence(t.Context(), nil, "lease-a"); err == nil || !strings.Contains(err.Error(), "needs a lease owner") {
			t.Fatalf("nil owner: %v", err)
		}
	})
	t.Run("owner error is not evidence", func(t *testing.T) {
		f := &chainOwnerFake{ev: quietChain("lease-a", d), err: errors.New("proc unreadable")}
		ev, err := collectChainEvidence(t.Context(), f.chainEvidence, "lease-a")
		if err == nil || ev != (osdChainEvidence{}) {
			t.Fatalf("ev %+v err %v", ev, err)
		}
	})
	t.Run("context ended before asking", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		f := &chainOwnerFake{ev: quietChain("lease-a", d)}
		if _, err := collectChainEvidence(ctx, f.chainEvidence, "lease-a"); !errors.Is(err, context.Canceled) || f.answered {
			t.Fatalf("err %v, owner asked %v", err, f.answered)
		}
	})
	t.Run("answer after the deadline is not evidence", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		f := &chainOwnerFake{ev: quietChain("lease-a", d), endsCtx: cancel}
		ev, err := collectChainEvidence(ctx, f.chainEvidence, "lease-a")
		if !errors.Is(err, context.Canceled) || ev != (osdChainEvidence{}) || !f.answered {
			t.Fatalf("ev %+v err %v", ev, err)
		}
		// The caller joins the error, so the verdict retains as unknown, not clear.
		var s osdDeviceClaims
		if v := judgeWith(t, &s, "lease-a", d, ev, err); v.outcome != osdChainRetainUnknown {
			t.Fatalf("verdict %+v", v)
		}
	})
}
