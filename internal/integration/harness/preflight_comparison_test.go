package harness

import (
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
)

func TestComparePreflightRejectsDisagreement(t *testing.T) {
	unavailable := fmt.Errorf("apply: %w", ceph.ErrEnvironmentUnavailable)
	for _, tc := range []struct {
		name      string
		rate      preflight.State
		operation error
		agrees    bool
	}{
		{"observed and succeeded", preflight.StateObserved, nil, true},
		{"observed and failed", preflight.StateObserved, errors.New("failed"), false},
		{"observed and refused by the environment", preflight.StateObserved, unavailable, false},
		{"unavailable and refused", preflight.StateUnavailable, unavailable, true},
		{"unavailable and succeeded", preflight.StateUnavailable, nil, false},
		{"unavailable and failed otherwise", preflight.StateUnavailable, ceph.ErrNativeFailure, false},
		{"unknown", preflight.StateUnknown, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capabilities := []preflight.Capability{preflight.CapabilityNetworkNetem, preflight.CapabilityNetworkRate}
			report := &preflight.Report{Capabilities: capabilities, Checks: []preflight.Check{
				{Key: preflight.CheckKeyNetworkNetem, Capabilities: capabilities, State: preflight.StateObserved},
				{Key: preflight.CheckKeyNetworkRate, Capabilities: capabilities[1:], State: tc.rate},
			}}
			if err := comparePreflight(report, capabilities, tc.operation); (err == nil) != tc.agrees {
				t.Fatalf("comparison: %v", err)
			}
		})
	}
}
