package multisite

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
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
		f, cli, _, _, _ := rgwRemovalFixture()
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
