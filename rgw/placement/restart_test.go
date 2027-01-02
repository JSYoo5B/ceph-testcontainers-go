package placement

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
)

func TestStoppedApplyRechecksCreationDocumentsAndPoolIDsBeforeStart(t *testing.T) {
	for _, change := range []string{"zonegroup", "zone", "replaced pool"} {
		t.Run(change, func(t *testing.T) {
			g, f := newRGWPlacementFixture()
			ctr := &interruptedGateway{PlacementContainer: f, failStart: true, started: "original"}
			g.Replace(ctr)
			p, err := create(t.Context(), g.Core, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			if err := apply(t.Context(), g.Core, p); err == nil || !ctr.stopped {
				t.Fatalf("first restart: %v, stopped=%t", err, ctr.stopped)
			}
			group, zone, poolID := gwtest.Clone(f.Group), gwtest.Clone(f.Zone), f.PoolID
			switch change {
			case "zonegroup":
				f.Group["default_placement"] = "foreign"
			case "zone":
				f.Zone["outside"] = "preserve"
			case "replaced pool":
				f.PoolID = 99 // distinct from every other pool in the fixture
			}
			// Reload cannot weaken the strict checks of the interrupted Apply.
			copyHandle := *p
			if err := reload(t.Context(), g.Core, &copyHandle); err == nil || !ctr.stopped || ctr.StartCount != 0 {
				t.Fatalf("resumed after %s drift: %v, starts=%d", change, err, ctr.StartCount)
			}
			f.Group, f.Zone, f.PoolID = group, zone, poolID
			if err := reload(t.Context(), g.Core, &copyHandle); err != nil || ctr.stopped || ctr.StartCount != 1 || ctr.StopCount != 1 {
				t.Fatalf("retry after restoring the creation policy: %v, starts=%d stops=%d", err, ctr.StartCount, ctr.StopCount)
			}
		})
	}
}

func TestStoppedRealmReloadRequiresPublishedTargetBeforeStart(t *testing.T) {
	g, f := realmPlacementFixture()
	ctr := &interruptedGateway{PlacementContainer: f, failStart: true, started: "original"}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err != nil {
		t.Fatal(err)
	}
	if err := reload(t.Context(), g.Core, p); err == nil || !ctr.stopped {
		t.Fatalf("first reload: %v, stopped=%t", err, ctr.stopped)
	}
	published := gwtest.Clone(f.CurrentPeriod)
	f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"] = []any{}
	if err := apply(t.Context(), g.Core, p); err == nil || !ctr.stopped || ctr.StartCount != 0 {
		t.Fatalf("started gateway after publication disappeared: %v, starts=%d", err, ctr.StartCount)
	}
	f.CurrentPeriod = published
	f.Group["unrelated"] = "allowed by Reload"
	if err := reload(t.Context(), g.Core, p); err != nil || ctr.stopped || ctr.StartCount != 1 {
		t.Fatalf("valid reload blocked: %v, starts=%d", err, ctr.StartCount)
	}
}

func TestGatewayStopFencesOtherPlacementsUntilGenerationChanges(t *testing.T) {
	g, f := newRGWPlacementFixture()
	ctr := &interruptedGateway{PlacementContainer: f, loseStopReply: true, started: "original"}
	g.Replace(ctr)
	a, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, a); err == nil {
		t.Fatal("lost Stop was accepted")
	}
	config := testConfig()
	config.Name = "second"
	b, err := create(t.Context(), g.Core, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, b); err == nil || ctr.StopCount != 0 || ctr.StartCount != 0 {
		t.Fatalf("second placement bypassed unconfirmed Stop: %v", err)
	}
	ctr.stopped = true
	if err := apply(t.Context(), g.Core, b); err == nil || !ctr.stopped || ctr.StartCount != 0 {
		t.Fatalf("second placement resumed the first placement's stop: %v", err)
	}
	if err := apply(t.Context(), g.Core, a); err == nil || !ctr.stopped || ctr.StartCount != 0 {
		t.Fatalf("first placement ignored the second placement's native edits: %v", err)
	}
	ctr.stopped, ctr.started = false, "externally reconciled"
	if err := apply(t.Context(), g.Core, b); err != nil || ctr.StartCount != 1 || ctr.StopCount != 1 {
		t.Fatalf("second placement failed fresh activation: %v", err)
	}
}

func TestRecoveredGatewayRetriesOnlyPostStartVerification(t *testing.T) {
	for _, followup := range []string{"same handle", "other handle", "external restart", "external stop"} {
		t.Run(followup, func(t *testing.T) {
			g, f := newRGWPlacementFixture()
			ctr := &interruptedGateway{PlacementContainer: f, loseCompletedStop: true, started: "original", losePostStartHostname: true}
			g.Replace(ctr)
			a, err := create(t.Context(), g.Core, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			if err := apply(t.Context(), g.Core, a); err == nil || ctr.stopped || ctr.StartCount != 1 {
				t.Fatalf("lost post-start read: %v, stopped=%t starts=%d", err, ctr.stopped, ctr.StartCount)
			}
			switch followup {
			case "same handle":
				if err := apply(t.Context(), g.Core, a); err != nil || ctr.StartCount != 1 || ctr.StopCount != 1 {
					t.Fatalf("retry cycled a healthy gateway: %v, starts=%d stops=%d", err, ctr.StartCount, ctr.StopCount)
				}
			case "other handle":
				config := testConfig()
				config.Name = "second"
				b, err := create(t.Context(), g.Core, config)
				if err != nil {
					t.Fatal(err)
				}
				if err := apply(t.Context(), g.Core, b); err != nil || ctr.StartCount != 2 || ctr.StopCount != 2 {
					t.Fatalf("second placement borrowed earlier verification: %v, starts=%d", err, ctr.StartCount)
				}
				if err := apply(t.Context(), g.Core, a); err == nil || ctr.StartCount != 2 {
					t.Fatalf("first placement claimed the second's activation: %v", err)
				}
			case "external restart":
				ctr.started = "external"
				if err := apply(t.Context(), g.Core, a); err == nil || ctr.StartCount != 1 {
					t.Fatalf("accepted unrelated generation as earlier activation: %v", err)
				}
				if err := apply(t.Context(), g.Core, a); err != nil || ctr.StartCount != 2 {
					t.Fatalf("fresh activation after replacement: %v", err)
				}
			case "external stop":
				ctr.stopped = true
				if err := apply(t.Context(), g.Core, a); err == nil || !ctr.stopped || ctr.StartCount != 1 {
					t.Fatalf("resumed externally stopped generation: %v", err)
				}
			}
		})
	}
}

func TestRejectedApplyDoesNotChangePendingReloadPolicy(t *testing.T) {
	g, f := newRGWPlacementFixture()
	ctr := &interruptedGateway{PlacementContainer: f, started: "original", losePostStartHostname: true}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := reload(t.Context(), g.Core, p); err == nil {
		t.Fatal("expected post-start read failure")
	}
	f.Group["unrelated"] = "allowed by Reload"
	if err := apply(t.Context(), g.Core, p); err == nil {
		t.Fatal("Apply accepted changed creation policy")
	}
	if err := reload(t.Context(), g.Core, p); err != nil || ctr.StopCount != 1 || ctr.StartCount != 1 {
		t.Fatalf("retry Reload: %v, stops=%d starts=%d", err, ctr.StopCount, ctr.StartCount)
	}
}

// The external operator completes its own start/stop cycle while Docker's
// successful Stop reply to placement is still in transit.
type stopWithReplacedGeneration struct{ *interruptedGateway }

func (g *stopWithReplacedGeneration) Stop(ctx context.Context, grace *time.Duration) error {
	if err := g.interruptedGateway.Stop(ctx, grace); err != nil {
		return err
	}
	if err := g.interruptedGateway.Start(ctx); err != nil {
		return err
	}
	return g.interruptedGateway.Stop(ctx, grace)
}

func TestAcknowledgedStopPreservesExternallyStoppedGeneration(t *testing.T) {
	g, f := newRGWPlacementFixture()
	ctr := &stopWithReplacedGeneration{&interruptedGateway{PlacementContainer: f, started: "original"}}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err == nil || !ctr.stopped || ctr.StartCount != 1 || ctr.StopCount != 2 {
		t.Fatalf("Apply after external cycle: %v, stopped=%t starts=%d stops=%d", err, ctr.stopped, ctr.StartCount, ctr.StopCount)
	}
}

func TestRestartFollowsConfiguredRealmDefaults(t *testing.T) {
	for _, scope := range []gwbase.Scope{{Realm: "r"}, {Realm: "r", Zone: "active-zone"}, {Realm: "r", Zonegroup: "active-group"}} {
		g, f := realmPlacementFixture()
		// Another realm is the native default, so an unscoped zone get or
		// zonegroup get answers with a zone of that realm.
		f.ForeignDefault = true
		realmGateway := gwbase.NewCore(gwbase.Params{Cluster: g.Cluster, Name: "default", Ports: gwbase.Ports{HTTP: 7480}, Container: &g.Container, Scope: scope,
			Gateways: func() []*gwbase.Core { return g.Registered }})
		g.Registered = []*gwbase.Core{realmGateway}
		p, err := create(t.Context(), realmGateway, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err := apply(t.Context(), realmGateway, p); err != nil {
			t.Fatal(err)
		}
		f.RealmDefaultZone = "another-zone"
		if err := reload(t.Context(), realmGateway, p); !errors.Is(err, ceph.ErrInvalidRequest) || f.StopCount != 0 {
			t.Fatalf("%+v: Reload after the realm's default zone changed = %v, stops=%d", scope, err, f.StopCount)
		}
		f.RealmDefaultZone = ""
		if err := reload(t.Context(), realmGateway, p); err != nil || f.StopCount != 1 || f.StartCount != 1 {
			t.Fatalf("%+v: Reload = %v, stops=%d starts=%d", scope, err, f.StopCount, f.StartCount)
		}
		// A gateway without a configured scope starts in the native defaults.
		g.Registered = []*gwbase.Core{g.Core}
		if err := reload(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrInvalidRequest) || f.StopCount != 1 {
			t.Fatalf("Reload without a configured scope = %v, stops=%d", err, f.StopCount)
		}
	}
}

// The gateway container runs period update, so its release decides in a
// cluster of another one.
func TestPeriodUpdatePinsTheZonegroupExceptOnAQuincyGateway(t *testing.T) {
	for _, tc := range []struct{ gateway, cluster, want string }{{"17.2.8", "18.2.8", ""}, {"18.2.8", "17.2.8", "group-id"}} {
		g, f := newRGWPlacementFixture()
		f.CurrentPeriod = map[string]any{"id": "period-id", "period_map": map[string]any{"zonegroups": []any{gwtest.Clone(f.Group)}}}
		g.Release = tc.gateway
		testhelper.TestSetCephVersion(g.Cluster, tc.cluster)
		_, _ = make(periodWriters).run(t.Context(), g.Core, gwtest.Scope(), "update")
		if len(f.Calls) == 0 || gwtest.Flag(f.Calls[0])("--zonegroup-id") != tc.want {
			t.Errorf("a %s gateway of a %s cluster ran %q", tc.gateway, tc.cluster, f.Calls[:1])
		}
	}
}
