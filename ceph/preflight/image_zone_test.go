package preflight

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/zoneimage"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestZoneImageRequiresBothOperationRoles(t *testing.T) {
	for _, tc := range []struct {
		name, agent string
		code        int
		want        State
		failure     bool
	}{
		{"complete", "sleep 1\nsh 1\nwc 1\nip 1\n", 0, StateObserved, false},
		{"missing wc", "sleep 1\nsh 1\nwc 0\nip 1\n", 0, StateUnavailable, false},
		{"truncated", "sleep 1\nsh 1\n", 0, StateUnknown, true},
		{"killed", "", 137, StateUnknown, true},
		{"missing shell", "", 127, StateUnavailable, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := &testContainer{id: "router", exec: func(_ context.Context, argv []string) (supervised.Report, error) {
				if !slices.Equal(argv, zoneimage.Argv(zoneimage.Router)) {
					t.Fatalf("router command %v", argv)
				}
				return supervised.Report{Stdout: []byte("sleep 1\nsh 1\ncat 1\nip 1\n")}, nil
			}}
			agent := &testContainer{id: "agent", exec: func(_ context.Context, argv []string) (supervised.Report, error) {
				if !slices.Equal(argv, zoneimage.Argv(zoneimage.Agent)) {
					t.Fatalf("agent command %v", argv)
				}
				return supervised.Report{ExitCode: tc.code, Stdout: []byte(tc.agent)}, nil
			}}
			p := &testProbes{starts: []testStart{{ctr: router}, {ctr: agent}}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: ImageContractZoneBoundary}})
			if (err != nil) != tc.failure || report.Images[0].Verdict() != tc.want {
				t.Fatalf("report=%+v err=%v", report, err)
			}
			if len(report.Helpers) != 2 || router.terminated != 1 || agent.terminated != 1 || !router.terminateCtxLive || !agent.terminateCtxLive {
				t.Fatalf("cleanup: %+v", report.Helpers)
			}
		})
	}
}

func TestZoneImageKeepsMissingRequirementWhenOtherRoleFails(t *testing.T) {
	router := &testContainer{id: "router", exec: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{Stdout: []byte("sleep 1\nsh 1\ncat 0\nip 1\n")}, nil
	}}
	p := &testProbes{starts: []testStart{{ctr: router}, {err: errors.New("engine unavailable")}}}
	report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: ImageContractZoneBoundary}})
	if err == nil || report.Images[0].Verdict() != StateUnavailable {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	if !report.Helpers[0].Released || !report.Helpers[1].Released {
		t.Fatalf("cleanup=%+v", report.Helpers)
	}
}

func TestZoneImageCancellationReleasesBothHelpers(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	router := &testContainer{id: "router", exec: func(context.Context, []string) (supervised.Report, error) {
		cancel()
		return supervised.Report{}, context.Canceled
	}}
	agent := &testContainer{id: "agent"}
	p := &testProbes{starts: []testStart{{ctr: router}, {ctr: agent}}}
	report, err := (checker{probes: func() prober { return p }}).checkImages(ctx, []ImageRequest{{Image: "image", Contract: ImageContractZoneBoundary}})
	if !errors.Is(err, context.Canceled) || report.Images[0].Verdict() != StateUnknown {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	for _, ctr := range []*testContainer{router, agent} {
		if ctr.terminated != 1 || !ctr.terminateCtxLive {
			t.Fatalf("cleanup: %+v", report.Helpers)
		}
	}
}
