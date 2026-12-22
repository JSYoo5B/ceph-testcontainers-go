package fault

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

func TestSiteRequiresExplicitClusters(t *testing.T) {
	for _, site := range []Site{nil, {nil}, {&ceph.Container{}}} {
		for _, apply := range []func(context.Context, Site) (*SiteLease, error){PauseSite, CrashSite} {
			if lease, err := apply(t.Context(), site); lease != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("invalid membership: %v %v", lease, err)
			}
		}
		if lease, err := ApplySiteLinkProfile(t.Context(), SiteLink{From: site, To: site}, NetworkProfile{}); lease != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("invalid link: %v %v", lease, err)
		}
	}
}

func TestSiteRestoreContinuesAfterFailure(t *testing.T) {
	var calls []int
	uncertain := errors.New("lost reply")
	effects := ZoneLease{undo: []func(context.Context) error{
		func(context.Context) error { calls = append(calls, 1); return nil },
		func(context.Context) error { calls = append(calls, 2); return uncertain },
	}}
	for _, restore := range []func(context.Context) error{(&SiteLease{effects: effects}).Restore, (&SiteLinkLease{effects: effects}).Restore} {
		calls = nil
		if err := restore(t.Context()); !errors.Is(err, uncertain) || !slices.Equal(calls, []int{2, 1}) {
			t.Fatalf("restore %v: %v", calls, err)
		}
	}
}

func TestSitePlanClassifiesEndpointInspection(t *testing.T) {
	s := siteSender{id: "daemon", network: "peer-bridge"}
	cause := errors.New("Docker unavailable")
	err := s.check(t.Context(), nshelper.Target{}, cause)
	if !errors.Is(err, cause) || !errors.Is(err, ceph.ErrEnvironmentUnavailable) || !strings.Contains(err.Error(), s.id) || !strings.Contains(err.Error(), s.network) {
		t.Fatalf("site inspection error: %v", err)
	}
}
