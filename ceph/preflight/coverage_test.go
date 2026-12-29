package preflight

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func checkOlderCapture(t *testing.T, report *Report) {
	t.Helper()
	for _, reason := range []string{"missing", "missing-association"} {
		older := *report
		older.Checks = slices.Clone(report.Checks)
		i := slices.IndexFunc(older.Checks, func(c Check) bool { return c.Key == CheckKeyCaptureSandbox })
		if reason == "missing" {
			older.Checks = slices.Delete(older.Checks, i, i+1)
		} else {
			older.Checks[i].Capabilities = nil
		}
		decoded, data := roundTripReport(t, &older)
		if strings.Contains(data, `"key":"capture.sandbox"`) != (reason != "missing") ||
			decoded.Verdict(CapabilityPacketCapture) != StateObserved || !strings.Contains(decoded.String(), "capture: observed") {
			t.Fatalf("recorded verdict changed: %s", decoded)
		}
		got := decoded.Coverage(Operation{Capability: CapabilityPacketCapture})
		if !got.Requested || got.Complete || got.Verdict != StateUnknown || !slices.Equal(got.Gaps, []CoverageGap{{CheckKeyCaptureSandbox, reason}}) {
			t.Fatalf("%s: %+v", reason, got)
		}
		netem := decoded.Coverage(Operation{Capability: CapabilityNetworkNetem})
		if decoded.state(CheckKeyCaptureNetRaw) != StateObserved || !netem.Complete || netem.Verdict != StateObserved {
			t.Fatalf("lost independent evidence: %+v, %+v", decoded.Checks, netem)
		}
	}
}

func TestCoverageRejectsInapplicableEvidence(t *testing.T) {
	for _, tc := range []struct {
		reason string
		key    CheckKey
		change func(*Report)
		both   bool
	}{
		{"missing", CheckKeyEngineOS, func(r *Report) {
			r.Checks = slices.DeleteFunc(r.Checks, func(c Check) bool { return c.Key == CheckKeyEngineOS })
		}, true},
		{"missing-association", CheckKeyEngineInfo, func(r *Report) {
			r.Checks[0].Capabilities = []Capability{CapabilityEngine, CapabilityBlockIOEIO}
		}, false},
		{"duplicate", CheckKeyBlockIOTargetDelay, func(r *Report) {
			other, _ := r.Lookup(CheckKeyBlockIOTargetDelay)
			other.State = StateUnavailable
			r.Checks = append(r.Checks, other)
		}, false},
		{"invalid-state", CheckKeyEngineInfo, func(r *Report) { r.Checks[0].State = "passed" }, true},
		{"unsupported-schema", "", func(r *Report) { r.SchemaVersion++ }, true},
		{"invalid-level", "", func(r *Report) { r.Level = "other" }, true},
		{"unexpected-association", CheckKeyBlockIOTargetError, func(r *Report) {
			r.Checks[len(r.Checks)-1].Capabilities = []Capability{CapabilityBlockIOEIO, CapabilityBlockIODelay}
		}, false},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			r, err := helperChecker(linuxEngine(), &testHelper{probe: probeOutput("linear", "error", "delay")}).check(t.Context(), helperRequest())
			if err != nil {
				t.Fatal(err)
			}
			tc.change(r)
			decoded, _ := roundTripReport(t, r)
			delay := decoded.Coverage(Operation{Capability: CapabilityBlockIODelay})
			if delay.Complete || delay.Verdict != StateUnknown || !slices.Equal(delay.Gaps, []CoverageGap{{tc.key, tc.reason}}) {
				t.Fatalf("delay: %+v", delay)
			}
			eio := decoded.Coverage(Operation{Capability: CapabilityBlockIOEIO})
			if eio.Complete == tc.both || (eio.Verdict == StateObserved) == tc.both {
				t.Fatalf("EIO: %+v", eio)
			}
		})
	}
}

func TestCoverageInspect(t *testing.T) {
	r, err := (checker{engine: func(context.Context) (engineClient, error) { return linuxEngine(), nil }}).check(t.Context(), Request{
		Capabilities: []Capability{CapabilityHostNetwork, CapabilityPacketCapture, CapabilityVolumeSubpath},
	})
	if err != nil {
		t.Fatal(err)
	}
	report, _ := roundTripReport(t, r)
	for _, key := range []Capability{CapabilityEngine, CapabilityVolumeSubpath} {
		if got := report.Coverage(Operation{Capability: key}); !got.Complete || got.Verdict != StateObserved {
			t.Fatalf("inspectable: %+v", got)
		}
	}
	for capability, key := range map[Capability]CheckKey{CapabilityHostNetwork: CheckKeyHostNetworkReach, CapabilityPacketCapture: CheckKeyCaptureSandbox} {
		got := report.Coverage(Operation{Capability: capability})
		if got.Complete || got.Verdict != StateUnknown || len(got.CollectionFailures) != 0 || !slices.Contains(got.Gaps, CoverageGap{key, "inspect-only"}) {
			t.Fatalf("helper: %+v", got)
		}
	}
	if report.state(CheckKeyHostNetworkReach) != StateUnknown || report.state(CheckKeyCaptureSandbox) != StateNotRun {
		t.Fatalf("inspect states: %+v", report.Checks)
	}
}

func TestCoverageKeepsFailuresSeparate(t *testing.T) {
	for _, failed := range []bool{false, true} {
		h := &testHelper{probe: probeOutput("linear", "error", "delay"), terminateErr: errors.New("cleanup failed")}
		if failed {
			h.probeErr = errors.New("probe failed")
		}
		r, err := helperChecker(linuxEngine(), h).check(t.Context(), helperRequest())
		if err == nil {
			t.Fatal("missing Observe error")
		}
		decoded, _ := roundTripReport(t, r)
		got := decoded.Coverage(Operation{Capability: CapabilityBlockIODelay})
		if !got.Complete || !slices.Equal(got.CleanupFailures, []string{"blockio.helper"}) {
			t.Fatalf("cleanup: %+v", got)
		}
		if failed {
			if got.Verdict != StateUnknown || !slices.Equal(got.CollectionFailures, []CheckKey{CheckKeyBlockIOImageTools}) || decoded.state(CheckKeyBlockIOTargetDelay) != StateNotRun {
				t.Fatalf("collection: %+v", got)
			}
		} else if got.Verdict != StateObserved || len(got.CollectionFailures) != 0 {
			t.Fatalf("cleanup changed verdict: %+v", got)
		}
	}
}

func TestCoverageOperationScope(t *testing.T) {
	// CPU limit and engine reachability have no engine.os dependency.
	report := &Report{SchemaVersion: SchemaVersion, Level: LevelHelper,
		Capabilities: []Capability{CapabilityEngine, CapabilityCPULimit},
		Checks:       plan([]Capability{CapabilityCPULimit}),
	}
	for i := range report.Checks {
		report.Checks[i].State = StateObserved
	}
	decoded, _ := roundTripReport(t, report)
	for _, capability := range decoded.Capabilities {
		got := decoded.Coverage(Operation{Capability: capability})
		if !got.Complete || got.Verdict != StateObserved {
			t.Fatalf("%s: %+v", capability, got)
		}
	}
	for _, op := range []Operation{
		{Capability: "other"}, {Capability: CapabilityEngine, RBD: RBDProbe{Mode: "raw"}},
		{Capability: CapabilityKernelRBD}, {Capability: CapabilityKernelRBD, RBD: RBDProbe{Mode: "raw", Filesystem: "xfs"}},
		{Capability: CapabilityKernelRBD, RBD: RBDProbe{Mode: "fresh", Filesystem: "other"}},
	} {
		got := decoded.Coverage(op)
		if got.Complete || got.Verdict != StateUnknown || !slices.Equal(got.Gaps, []CoverageGap{{"", "invalid-operation"}}) {
			t.Fatalf("invalid %+v: %+v", op, got)
		}
	}
}
