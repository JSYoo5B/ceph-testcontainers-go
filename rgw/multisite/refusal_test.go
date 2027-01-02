package multisite

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// TestRGWTopologyRefusalsBeforeChangesAreInvalidRequests runs each refusal
// of AddZone, AddZonegroup and RemoveZone that comes before any native
// command and requires ceph.ErrInvalidRequest and no command.
func TestRGWTopologyRefusalsBeforeChangesAreInvalidRequests(t *testing.T) {
	for name, refuse := range map[string]struct {
		want string
		run  func(*Fixture) error
	}{
		"AddZone name": {"invalid RGW fixture or zone name", func(f *Fixture) error { _, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "-d"}); return err }},
		"AddZone zonegroup name": {"invalid RGW zone or zonegroup name", func(f *Fixture) error {
			_, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "d", Zonegroup: "a\tb"})
			return err
		}},
		"AddZone detached name": {"detached RGW zones", func(f *Fixture) error {
			f.topology.removed = map[string]*rgwZoneRemoval{"d": {state: &rgwZoneState{}}}
			_, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "d"})
			return err
		}},
		"AddZone pending removal": {"pending RGW zone removal", func(f *Fixture) error {
			f.topology.removed = map[string]*rgwZoneRemoval{"x": {state: &rgwZoneState{}}}
			_, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "d"})
			return err
		}},
		"AddZone detached cluster": {"detached RGW storage clusters", func(f *Fixture) error {
			cluster := zoneCluster()
			f.topology.removed = map[string]*rgwZoneRemoval{"x": {state: &rgwZoneState{cluster: cluster}, converged: true, gatewayRemoved: true, clientRemoved: true}}
			_, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "d", Cluster: cluster})
			return err
		}},
		"AddZone unknown zonegroup": {"requires an owned zonegroup", func(f *Fixture) error {
			_, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "d", Zonegroup: "new"})
			return err
		}},
		"AddZone terminated": {"initialized and running", func(f *Fixture) error {
			f.closed = true
			_, err := f.AddZone(t.Context(), "image", ZoneConfig{Name: "d"})
			return err
		}},
		"AddZonegroup name": {"valid name and at least one zone", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: " ap", Zones: []ZoneConfig{{Name: "d"}}})
			return err
		}},
		"AddZonegroup no zones": {"valid name and at least one zone", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "ap"})
			return err
		}},
		"AddZonegroup owned group": {"zonegroup eu is already owned", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "eu", Zones: []ZoneConfig{{Name: "d"}}})
			return err
		}},
		"AddZonegroup unknown master": {"master must name", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "ap", MasterZone: "e", Zones: []ZoneConfig{{Name: "d"}}})
			return err
		}},
		"AddZonegroup conflicting zonegroup": {"conflicting zonegroup", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "ap", Zones: []ZoneConfig{{Name: "d", Zonegroup: "eu"}}})
			return err
		}},
		"AddZonegroup zone name": {"invalid RGW zone name", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "ap", Zones: []ZoneConfig{{Name: "d"}, {Name: "e\x01"}}})
			return err
		}},
		"AddZonegroup owned zone": {"zone a is already owned", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "ap", Zones: []ZoneConfig{{Name: "d"}, {Name: "a"}}})
			return err
		}},
		"AddZonegroup repeated zone": {"duplicate RGW zone d", func(f *Fixture) error {
			_, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "ap", Zones: []ZoneConfig{{Name: "d"}, {Name: "d"}}})
			return err
		}},
		"RemoveZone name": {"invalid RGW fixture or zone name", func(f *Fixture) error { return f.RemoveZone(t.Context(), "b\n") }},
	} {
		f, cli, _, _, _ := rgwRemovalFixture(t)
		f.realm.system = func() (string, string) { return "access", "secret" }
		err := refuse.run(f)
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), refuse.want) || len(cli.calls) != 0 {
			t.Errorf("%s returned %v after %d commands", name, err, len(cli.calls))
		}
	}
}

// TestRGWSyncPolicyRefusalsBeforeChangesAreInvalidRequests does the same for
// the sync group operations whose input is refused before any command.
func TestRGWSyncPolicyRefusalsBeforeChangesAreInvalidRequests(t *testing.T) {
	for name, refuse := range map[string]func(context.Context, *SyncGroup) error{
		"RemovePipe": func(ctx context.Context, g *SyncGroup) error { return g.RemovePipe(ctx, "bad id") },
		"SetStatus":  func(ctx context.Context, g *SyncGroup) error { return g.SetStatus(ctx, "paused") },
		"WaitBucketSyncReady pipe": func(ctx context.Context, g *SyncGroup) error {
			_, err := g.WaitBucketSyncReady(ctx, "bad id", "source", "destination")
			return err
		},
		"WaitBucketSyncReady zones": func(ctx context.Context, g *SyncGroup) error {
			_, err := g.WaitBucketSyncReady(ctx, "selected", "source", "source")
			return err
		},
	} {
		_, cli, g := newRGWSyncBucketStatusFixture(t)
		before := len(cli.calls)
		if err := refuse(t.Context(), g); !errors.Is(err, ceph.ErrInvalidRequest) || len(cli.calls) != before {
			t.Errorf("%s returned %v after %d commands", name, err, len(cli.calls)-before)
		}
	}
}

// TestRGWMultisiteRefusesChangedResources lets a fixture resource change after
// an observation or an operation captured it. Each refusal comes from a
// complete reply or from the fixture's own state.
func TestRGWMultisiteRefusesChangedResources(t *testing.T) {
	policyImport := func(t *testing.T, change func(*Fixture, *SyncGroup)) error {
		f, _, g := newRGWPolicyImportFixture(t)
		target, _, err := g.admitPolicyImport(t.Context(), "destination")
		if err != nil {
			t.Fatal(err)
		}
		change(f, g)
		_, fatal, err := target.sample(t.Context())
		if !fatal {
			t.Error("the changed import is not final")
		}
		return err
	}
	bucketWatch := func(t *testing.T, change func(*Fixture, *SyncGroup)) error {
		f, _, g := newRGWSyncBucketStatusFixture(t)
		pins := &bucketSyncWatchPins{group: g}
		if _, err := pins.read(t.Context(), f, "selected", "source", "destination"); err != nil {
			t.Fatal(err)
		}
		change(f, g)
		_, err := pins.read(t.Context(), f, "selected", "source", "destination")
		return err
	}
	bucketWait := func(t *testing.T, change func(*Fixture, *SyncGroup)) error {
		f, cli, g := newRGWSyncBucketStatusFixture(t)
		cli.cancelOnBucketStatus = func() { change(f, g) }
		cli.bucketStatusOutput = strings.Replace(rgwReadyBucketStatus, `"behind_shards":[]`, `"behind_shards":[{"shard_id":0}]`, 1)
		_, err := g.WaitBucketSyncReady(t.Context(), "selected", "source", "destination")
		return err
	}
	changeGroup := func(_ *Fixture, g *SyncGroup) {
		g.state.group = syncJSONClone(g.state.group)
		g.state.group["status"] = "allowed"
	}
	detach := func(f *Fixture, _ *SyncGroup) { f.realm.destinationClient = nil }
	customize := func(options []testcontainers.ContainerCustomizer, env map[string]string) error {
		req := &testcontainers.GenericContainerRequest{}
		req.Env = env
		for _, option := range options {
			if err := option.Customize(req); err != nil {
				return err
			}
		}
		return nil
	}
	for name, refuse := range map[string]struct {
		want string
		run  func(*testing.T) error
	}{
		"policy import outside the pipes": {"outside the owned policy pipes", func(t *testing.T) error {
			_, _, g := newRGWPolicyImportFixture(t)
			_, err := g.WaitBucketPolicyReady(t.Context(), "source")
			return err
		}},
		"policy import group": {"changed since the policy import", func(t *testing.T) error { return policyImport(t, changeGroup) }},
		"policy import zone":  {"no longer the attached owned zone", func(t *testing.T) error { return policyImport(t, detach) }},
		"bucket wait group":   {"changed during bucket readiness wait", func(t *testing.T) error { return bucketWait(t, changeGroup) }},
		"bucket wait zone":    {"no longer attached and owned", func(t *testing.T) error { return bucketWait(t, detach) }},
		"bucket watch group":  {"changed since the baseline", func(t *testing.T) error { return bucketWatch(t, changeGroup) }},
		"bucket watch zone":   {"no longer attached", func(t *testing.T) error { return bucketWatch(t, detach) }},
		"bucket status checkpoint": {"checkpoint policy was externally changed", func(t *testing.T) error {
			f, cli, g := newRGWSyncBucketStatusFixture(t)
			checkpoint, err := g.bucketCheckpoint(t.Context(), "selected", "source", "destination")
			if err != nil {
				t.Fatal(err)
			}
			syncNativeGroup(cli.bucketPolicy, g.ID())["status"] = "forbidden"
			_, err = f.syncBucketStatus(t.Context(), checkpoint)
			return err
		}},
		"sync wait zone": {"no longer attached and owned", func(t *testing.T) error {
			f, _, _, _ := newRGWSyncTestFixture()
			return f.checkSyncWaitPins(map[string]syncWaitZonePin{"destination": {id: "another-id", client: f.realm.destinationClient}})
		}},
		"forwarding signer": {"forwarding signer", func(*testing.T) error {
			return customize([]testcontainers.ContainerCustomizer{gatewayCompatibility(true)}, map[string]string{"CEPH_RGW_FORWARD_V2": "1"})
		}},
		"Beast request mode": {"Beast request mode", func(*testing.T) error {
			return customize([]testcontainers.ContainerCustomizer{gatewayCompatibility(true)}, map[string]string{"CEPH_RGW_SYNC_BEAST": "1"})
		}},
		"timing marker": {"startup marker", func(*testing.T) error {
			return customize(TimingProfile{}.gatewayOptions(nil, nil), map[string]string{incrementalTimingEnv: "1"})
		}},
		"period pull without setup": {"system credentials are unavailable", func(t *testing.T) error {
			cli := &rgwScriptCLI{}
			err := newPhaseFixture(cli, cli).PullSourcePeriod(t.Context())
			if len(cli.ops) != 0 {
				t.Errorf("the refused pull ran %q", cli.ops)
			}
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if err := refuse.run(t); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), refuse.want) {
					t.Errorf("returned %v", err)
				}
			})
		})
	}
}
